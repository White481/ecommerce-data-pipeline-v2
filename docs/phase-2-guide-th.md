# Phase 2: Data Quality + กักแถวเสีย (pandera)

**เป้าหมาย:** ข้อมูลเสียต้องถูกจับได้ก่อนเข้า warehouse และต้องรู้ว่าทิ้งไปกี่แถว เพราะอะไร

**Definition of Done**
- [ ] `make load` พิมพ์สรุป read / rejected / inserted / updated / unchanged ทุกตาราง
- [ ] แถวเสียไปอยู่ใน `audit.rejected_rows` พร้อมเหตุผล ส่วนแถวดีโหลดเข้าได้ตามปกติ
- [ ] ถ้าแถวเสียเกิน 5% จะไม่โหลดอะไรเลย (circuit breaker)
- [ ] `make test` ผ่าน (55 test)

```bash
git switch -c phase-2-data-quality
pip install -r requirements.txt    # มี pandera==0.36.0 เพิ่มมา
make setup                          # เพิ่มตาราง audit.rejected_rows + คอลัมน์ rows_rejected
```

---

## ขั้น 1: ทำไมต้อง validate ก่อนโหลด

Phase 1 ให้ Postgres เป็นคนตรวจ type ถ้ามีแถวเสียแค่ 1 แถวใน 100,000 แถว **ทั้งไฟล์จะล้ม** ผลคือเราได้แค่ 2 ทางเลือกที่ไม่ดีทั้งคู่: ไม่ได้ข้อมูลเลย หรือต้องไปแก้ไฟล์ต้นทางเอง

Phase 2 ใช้ **quarantine pattern**:
- แถวดี → โหลดเข้า `raw.*`
- แถวเสีย → เก็บไว้ใน `audit.rejected_rows` พร้อมเหตุผลและข้อมูลเดิมทั้งแถว (JSONB) **ไม่ทิ้งเงียบๆ** มีคนมาตรวจทีหลังได้

## ขั้น 2: `ingest/validate.py` เขียนกฎของแต่ละตาราง

กฎเขียนเป็น dict อ่านง่าย 1 คอลัมน์ = 1 `Rule(type, nullable, checks)` ตัวอย่าง:

```python
"price":        Rule(FLOAT, nullable=False, checks=(Check.gt(0),)),
"review_score": Rule(INT,   nullable=False, checks=(Check.in_range(1, 5),)),
"order_status": Rule(TEXT,  nullable=False, checks=(Check.isin(ORDER_STATUSES),)),
"customer_state": Rule(TEXT, checks=(STATE,)),   # ต้องเป็นตัวใหญ่ 2 ตัว เช่น SP
```

**กฎต้องมาจากความจริงของข้อมูล ไม่ใช่เดาเอา** เช่น `payment_installments` ใช้ `>= 0` ไม่ใช่ `> 0` เพราะ Olist มีรายการผ่อน 0 งวดและ voucher มูลค่า 0.00 อยู่จริง ถ้าเขียนกฎเข้มเกินไป เราจะทิ้งข้อมูลดีไปด้วย

> `INT = "Int64"` ตัว I ใหญ่ คือ integer ของ pandas ที่เก็บค่าว่างได้ (`int64` ตัวเล็กเก็บค่าว่างไม่ได้)

### ทำไมต้องตรวจ 2 รอบ

ผมลองแล้วพบว่าถ้า `price = "abc"` pandera จะแปลงเป็นตัวเลขไม่ได้ แล้ว `Check.gt(0)` จะพังทั้งคอลัมน์ จนจับแถวอื่นที่ `price = -1` ไม่ได้ เลยแยกเป็น
1. **รอบ types:** แต่ละค่าแปลงเป็น type ที่ควรเป็นได้มั้ย (`coerce=True`)
2. **รอบ rules:** ทำกับค่าที่แปลงแล้ว (ไม่ว่าง, ช่วงค่า, ค่าที่อนุญาต)

แถวที่ไม่ผ่านรอบ 1 จะถูกตัดออกก่อนเข้ารอบ 2

### ของที่ validate.py **ไม่** ทำ (ตั้งใจ)

**key ซ้ำ** ไม่นับว่าเป็นแถวเสีย เพราะแปลว่า grain ที่เราออกแบบไว้ผิด ซึ่งเป็นปัญหาของการออกแบบ ไม่ใช่ของข้อมูลแถวใดแถวหนึ่ง เลยให้ loader หยุดทั้งไฟล์เหมือนใน Phase 1

## ขั้น 3: ต่อเข้ากับ `load_raw.py`

ลำดับใหม่:
```
อ่าน CSV เป็นข้อความ (ทุกค่าเป็น string) → เช็ก header
  → split_good_bad()          แยกแถวดี/แถวเสีย
  → save_rejected()           เขียนแถวเสียลง audit (transaction แยก)
  → circuit breaker           เสียเกิน 5% → หยุด ไม่โหลดอะไร
  → COPY แถวดี → stage → upsert   (transaction เดียว เหมือน Phase 1)
```

จุดที่ควรสังเกต:
- **อ่านทุกค่าเป็น string** (`dtype=str, keep_default_na=False`) แล้วโหลด**ค่าเดิม**ของแถวดีเข้าไป ส่วนค่าที่แปลงแล้วใช้แค่ตอนตรวจ raw จึงยังเก็บข้อมูลตามที่ได้มาจริง
- **แถวเสียเขียนคนละ transaction** แม้ circuit breaker จะหยุดการโหลด เราก็ยังเห็นได้ว่าแถวไหนเสีย
- **ตัวเลขยังรวมกันได้พอดี:** `read = rejected + inserted + updated + unchanged` ใช้เป็น reconciliation แบบง่ายได้

## ขั้น 4: Circuit breaker

```python
MAX_REJECT_RATE = float(os.getenv("MAX_REJECT_RATE", "0.05"))
```
แถวเสียไม่กี่แถวเป็นเรื่องปกติ แต่ถ้าเสีย 20% มักแปลว่า**ต้นทางเปลี่ยน format** (เช่น เปลี่ยนรูปแบบวันที่) ถ้ายังโหลดต่อเงียบๆ dashboard จะเห็นยอดขายหายไป 20% โดยที่ไม่มีใครรู้สาเหตุ หยุดแล้วแจ้งเตือนดีกว่า ปรับค่าได้ใน `.env`

## ขั้น 5: `sql/raw_tables.sql` มี migration ครั้งแรก

```sql
ALTER TABLE audit.pipeline_runs ADD COLUMN IF NOT EXISTS rows_rejected INTEGER;
```
`CREATE TABLE IF NOT EXISTS` **ไม่แก้ตารางที่มีอยู่แล้ว** ถ้าคุณรัน Phase 1 ไปแล้ว ตารางเดิมจะไม่มีคอลัมน์ใหม่ เลยต้องใช้ `ALTER` แยก นี่คือ "schema migration" แบบง่ายที่สุด (งานจริงมักใช้ tool อย่าง Alembic หรือ Flyway)

## ขั้น 6: ลองเล่น

```bash
make load      # ดูคอลัมน์ rejected
make rejects   # ดูแถวเสียล่าสุดและเหตุผล
```

ลองทำให้ข้อมูลเสียเอง: copy `data/olist/olist_order_items_dataset.csv` ไปเก็บไว้ก่อน แล้วแก้ price ของบางแถวเป็น `-1` แล้ว `make load` จะเห็น rejected เพิ่มขึ้น ส่วนแถวอื่นยังโหลดได้ปกติ ลองแก้ราคาให้เสีย 10% ของไฟล์ จะเห็น circuit breaker ทำงาน (อย่าลืม copy ไฟล์เดิมกลับมาหลังลองเสร็จ)

ใน `make psql` ลองดู payload:
```sql
SELECT reason, payload->>'price' FROM audit.rejected_rows ORDER BY id DESC LIMIT 5;
```

## ขั้น 7: Tests

- `tests/test_validate.py` (unit test ไม่ใช้ DB) ใช้ `@pytest.mark.parametrize` ทดสอบ 14 กรณีเสียในฟังก์ชันเดียว ทุกกรณีต้องเช็กว่าแถวดียังผ่าน และเหตุผลระบุชื่อคอลัมน์ถูกต้อง
- `tests/sample_data.py` เก็บข้อมูลตัวอย่างที่ unit test กับ integration test ใช้ร่วมกัน
- integration test เพิ่ม 3 ตัว:
  - แถวเสีย 1 แถว → ถูกกัก, อีก 2 แถวโหลดได้, payload ยังเป็นค่าเดิม
  - เสีย 2 ใน 3 แถว → circuit breaker หยุด แต่แถวเสียยังถูกเก็บ และข้อมูลเดิมใน raw ไม่ถูกแตะ
  - ค่าที่ pandera ยอมรับแต่ Postgres เก็บไม่ได้ (ตัวเลขใหญ่เกิน `NUMERIC(12,2)`) → rollback ทั้งไฟล์

```bash
make test-unit   # เร็ว ไม่ต้องเปิด Docker
make test
```

---

## คำถามสัมภาษณ์ที่ควรตอบได้

1. **เจอแถวเสียแล้วทำยังไง?** แยกไปกักไว้ใน quarantine table พร้อมเหตุผล ไม่ทิ้งเงียบๆ และไม่ให้ทั้ง batch ล้ม
2. **ถ้าข้อมูลเสียครึ่งไฟล์ล่ะ?** circuit breaker หยุดการโหลด เพราะน่าจะเป็นปัญหาที่ต้นทาง ไม่ใช่แค่แถวเสียไม่กี่แถว
3. **validate ใน Python กับ test ใน dbt ต่างกันยังไง?** pandera ตรวจ**แต่ละแถวก่อนเข้า** warehouse ส่วน dbt test (Phase 4) ตรวจ**ความสัมพันธ์ข้ามตาราง**หลังโหลด เช่น ทุก order_items ต้องมี order อยู่จริง
4. **key ซ้ำเป็นแถวเสียมั้ย?** ไม่ใช่ มันแปลว่า grain ผิด ต้องหยุดแล้วกลับไปทบทวนการออกแบบ

## ข้อจำกัด

- ถ้าแถวไหน type ผิด จะรายงานแค่ error ของรอบ types ไม่ได้ตรวจกฎรอบ 2 ต่อ
- กฎที่เกี่ยวกับหลายคอลัมน์ (เช่น วันส่งของต้องไม่ก่อนวันสั่งซื้อ) ยังไม่ได้ใส่ เพราะยังไม่ได้เช็กกับข้อมูลจริงว่า Olist มีกรณีแบบนี้กี่แถว ไว้ทำเป็น dbt test ใน Phase 4 ดีกว่า
- อ่านทั้งไฟล์เข้า memory (geolocation 1 ล้านแถวใช้เวลาประมาณ 5 วินาที ยังไม่มีปัญหา) ถ้าข้อมูลใหญ่กว่านี้มากต้องอ่านเป็น chunk
