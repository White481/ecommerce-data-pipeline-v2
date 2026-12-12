# Phase 1: โหลดข้อมูลแบบ Idempotent + Audit (Olist)

**เป้าหมาย:** รัน `make load` กี่รอบก็ได้ข้อมูลเท่าเดิม และทุกครั้งที่รันมีบันทึกว่าเกิดอะไรขึ้น

**Definition of Done**
- [ ] `make load` รอบที่ 2 ขึ้น `inserted 0, updated 0` ทุกตาราง (ยกเว้น geolocation ดูข้อ 3)
- [ ] ลบบางแถวใน DB แล้ว `make load` ใหม่ → แถวกลับมาครบ
- [ ] `make test` ผ่าน (มี integration test ที่ทดสอบสองข้อบน)

ไฟล์ใหม่ทั้งหมดอยู่ใน `de-foundation/` เหมือนเดิม แนะนำให้พิมพ์ตามทีละไฟล์ตามลำดับข้างล่าง

---

## ขั้น 0: เตรียม branch และข้อมูล

```bash
git switch main && git pull
git switch -c phase-1-idempotent-load
make up && make download     # ต้องมี 9 ไฟล์ใน data/olist/
```

## ขั้น 1: หา "grain" ก่อนเขียนโค้ด (สำคัญที่สุด)

**Grain = 1 แถวในตารางนี้คืออะไร** และคอลัมน์ไหนที่ทำให้แถวไม่ซ้ำ (key) ถ้าตอบผิด ตัวเลขทุกอย่างหลังจากนี้จะผิดหมด

| ตาราง | 1 แถว = | key |
|---|---|---|
| orders | 1 คำสั่งซื้อ | `order_id` |
| order_items | 1 บรรทัดสินค้าในคำสั่งซื้อ | `order_id + order_item_id` |
| order_payments | 1 การจ่ายเงิน (1 order จ่ายหลายช่องทางได้) | `order_id + payment_sequential` |
| order_reviews | 1 รีวิวของ 1 order | `review_id + order_id` ⚠️ |
| customers | 1 customer_id | `customer_id` ⚠️ |
| geolocation | จุดพิกัด 1 จุด | **ไม่มี key** ⚠️ |

จุดที่ต้องระวัง (เป็นคำถามสัมภาษณ์ได้ดีมาก):
- **`review_id` อย่างเดียวไม่ unique** รีวิวเดียวผูกกับหลาย order ได้ จึงต้องใช้ 2 คอลัมน์
- **`customer_id` ของ Olist ไม่ใช่ "คน"** ทุก order ได้ customer_id ใหม่ ตัวที่แทนคนจริงคือ `customer_unique_id` (จะใช้ใน Phase 4)
- **geolocation มีแถวซ้ำแบบเหมือนกันทุกคอลัมน์** ไม่มีอะไรระบุแถวได้ จึงใช้วิธีอื่น (ข้อ 3)

> **ลองเอง:** หลังโหลดแล้ว ใน `make psql` ลอง
> `SELECT review_id, COUNT(*) FROM raw.order_reviews GROUP BY 1 HAVING COUNT(*) > 1 LIMIT 5;`
> จะเห็นว่า review_id ซ้ำจริง

## ขั้น 2: `sql/raw_tables.sql` สร้างตาราง

- ตารางละ 1 ไฟล์ CSV ชื่อคอลัมน์เหมือน header เป๊ะ
- **PRIMARY KEY = grain** สิ่งนี้แหละที่ทำให้ upsert ได้
- **zip code เป็น TEXT ไม่ใช่ INTEGER** เพราะ `01037` จะกลายเป็น `1037` ถ้าเป็นตัวเลข
- **ไม่ใส่ foreign key ใน raw** raw ต้องเก็บข้อมูลตามที่มาจริง แม้จะไม่ครบ ไปตรวจความสัมพันธ์ใน dbt (Phase 4)
- ทุกตารางมี `_run_id` (run ไหนเขียนแถวนี้) และ `_loaded_at` ไว้สืบย้อน (lineage)
- `audit.pipeline_runs` เก็บ 1 แถวต่อ 1 ตารางต่อ 1 รอบ: อ่านกี่แถว / insert / update / ไม่เปลี่ยน / error

**ทำไมไม่ใส่ใน `init.sql`:** init.sql รันแค่ครั้งแรกตอน volume ว่าง ตารางที่เพิ่มทีหลังจะไม่ถูกสร้าง เลยทำ `make setup` ที่รันซ้ำได้ (`IF NOT EXISTS`) แทน

```bash
make setup
```

## ขั้น 3: `ingest/tables.py` บอกว่าไฟล์ไหนไปตารางไหน

เป็น "config" ล้วนๆ: ชื่อตาราง, ชื่อไฟล์, header ที่คาดหวัง, key
- มี key → **upsert**
- ไม่มี key (geolocation) → **full refresh** = `TRUNCATE` แล้วโหลดใหม่ใน transaction เดียว ก็ idempotent เหมือนกัน (รันกี่รอบก็ได้ 1 ล้านแถวเท่าเดิม) แต่ทุกรอบเขียนใหม่ทั้งหมด เหมาะกับตารางอ้างอิงที่ไม่มี key

## ขั้น 4: `ingest/load_raw.py` หัวใจของ Phase 1

ต่อ 1 ตาราง ทำ 4 อย่าง **ใน transaction เดียว** (`engine.begin()`) ถ้าพังตรงไหน ตารางจะกลับเป็นเหมือนเดิมทั้งหมด ไม่มีข้อมูลครึ่งๆ กลางๆ

1. **เช็ก header** ถ้าชื่อคอลัมน์เปลี่ยน (schema drift) หยุดทันที ดีกว่าโหลดข้อมูลผิดคอลัมน์เงียบๆ
2. **`COPY` เข้า temp table (stage)** COPY คือตัวโหลดแบบ bulk ของ Postgres เร็วกว่า `to_sql` มาก และจัดการ comma / ขึ้นบรรทัดใหม่ในข้อความรีวิวให้เอง ค่าว่างกลายเป็น NULL
3. **เช็ก key ซ้ำใน stage** ถ้าซ้ำแปลว่า grain ที่คิดไว้ผิด → error พร้อมตัวอย่าง
4. **Upsert:**
   ```sql
   INSERT INTO raw.orders AS t (...) SELECT ... FROM stage
   ON CONFLICT (order_id) DO UPDATE SET ... 
   WHERE ROW(t.cols...) IS DISTINCT FROM ROW(EXCLUDED.cols...)   -- อัปเดตเฉพาะที่ค่าเปลี่ยนจริง
   RETURNING (xmax = 0) AS inserted                              -- true = insert, false = update
   ```
   - `ON CONFLICT` = มี key นี้แล้วให้ update แทน insert
   - `IS DISTINCT FROM` = ถ้าค่าเหมือนเดิมไม่ต้องเขียนทับ รอบ 2 จึงได้ `updated 0` (ใช้แทน `!=` เพราะเทียบ NULL ได้ถูก)
   - `xmax = 0` = ทริกของ Postgres ไว้นับว่าแถวไหน insert แถวไหน update

**ทำไม audit ต้องอยู่คนละ transaction:** ถ้าโหลดพังแล้ว rollback แถว audit ที่อยู่ใน transaction เดียวกันจะหายไปด้วย เลยเขียน `running` ก่อน (transaction แยก) แล้วค่อย update เป็น `success`/`failed` ทีหลัง

## ขั้น 5: ลองรันและพิสูจน์ idempotency

```bash
make load      # รอบแรก: inserted = จำนวนแถว
make load      # รอบสอง: inserted 0, updated 0, unchanged = ทั้งหมด
make runs      # ดูประวัติใน audit.pipeline_runs
```

ลองลบแล้วโหลดคืน:
```sql
DELETE FROM raw.orders WHERE order_purchase_timestamp >= '2018-08-01';
```
แล้ว `make load` อีกที ต้องเห็น `inserted` เท่ากับจำนวนที่ลบไป

> geolocation จะขึ้น inserted ~1 ล้านทุกรอบ เพราะเป็น full refresh แต่จำนวนแถวในตารางเท่าเดิมเสมอ

## ขั้น 6: Tests

- `tests/test_load_raw.py` unit test ไม่ต้องใช้ DB (เช็ก header, SQL ที่สร้าง)
- `tests/test_load_idempotent.py` integration test ใช้ Postgres จริง แต่สร้าง **database แยกชื่อ `ecommerce_test`** แล้วลบทิ้งตอนจบ ข้อมูลจริงไม่โดนแตะ ถ้าไม่ได้ `make up` ไว้จะ skip เอง
  - โหลด 2 รอบ → count เท่าเดิม
  - ลบแถว → โหลดใหม่ → กลับมา
  - ค่าเปลี่ยน → updated 1 และ `_run_id` ชี้ run ล่าสุด
  - key ซ้ำ / ราคาเป็นตัวอักษร / header เปลี่ยน → `failed` และตาราง**ไม่เปลี่ยนเลยสักแถว**

```bash
make test        # ทั้งหมด
make test-unit   # เฉพาะที่ไม่ต้องใช้ DB
make lint
```

แล้ว commit, push, เปิด PR `phase-1-idempotent-load` → merge

---

## คำถามสัมภาษณ์ที่ควรตอบได้หลังจบ Phase 1

1. **Idempotent คืออะไร ทำไมสำคัญ?** รัน N ครั้งได้ผลเท่ารัน 1 ครั้ง จำเป็นเพราะ job ล้มแล้ว retry หรือ backfill เป็นเรื่องปกติ
2. **ทำไมไม่ใช้ `to_sql(if_exists="append")`?** รันซ้ำแล้วข้อมูลซ้ำ ไม่มี key กันไว้
3. **Upsert กับ full refresh ต่างกันยังไง เลือกยังไง?** มี key ที่ไว้ใจได้ → upsert, ไม่มี key หรือตารางเล็ก → full refresh
4. **ถ้าโหลดพังกลางไฟล์จะเกิดอะไร?** transaction rollback ตารางเหมือนเดิม และมีแถว `failed` ใน audit บอกเหตุผล
5. **Grain ของ order_reviews คืออะไร รู้ได้ยังไง?** เช็กด้วย `GROUP BY ... HAVING COUNT(*) > 1` ก่อนตัดสินใจ

## ข้อจำกัดที่รู้อยู่ (เขียนใน README ได้)

- Phase 1 โหลดทั้งไฟล์ทุกครั้ง (full snapshot) การโหลดแบบทยอยรายวันคือ Phase 3
- ยังไม่มีการแยกแถวเสีย ถ้ามี 1 แถวเสีย ทั้งไฟล์ fail → Phase 2 (pandera + `audit.rejected_rows`) จะแก้ตรงนี้
- แถวที่ถูกลบออกจากไฟล์ต้นทาง จะยังอยู่ใน raw (upsert ไม่ลบ) เป็นพฤติกรรมที่ตั้งใจ
