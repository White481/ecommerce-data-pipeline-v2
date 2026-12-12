# Phase 0: Foundation ทีละขั้น (ทำ repo ใหม่ตั้งแต่ศูนย์)

ไฟล์ทุกตัวที่ต้องใช้อยู่ใน `de-foundation/` วิธีที่ได้ผลที่สุดคือ **พิมพ์ตามเองทีละไฟล์** แล้วค่อยเปิดไฟล์ของผมเทียบ อย่า copy ทั้งโฟลเดอร์ทีเดียว เพราะจุดประสงค์คือให้ตอบได้ว่าแต่ละบรรทัดมีไว้ทำไม

**เป้าหมายของ Phase 0 (Definition of Done):** คนอื่น clone repo ไปแล้วทำแค่ `cp .env.example .env` → `make up` → `make check-db` ก็เห็นคำว่า `Schemas OK`

**ต้องมีในเครื่องก่อนเริ่ม:** Git, Python 3.11 ขึ้นไป, Docker Desktop (เปิดไว้ด้วย), `make` (ถ้าใช้ Windows ให้ทำใน WSL) และบัญชี Kaggle

---

## ขั้น 1: สร้าง repo และ branch

1. ไปที่ GitHub → New repository ตั้งชื่อเช่น `ecommerce-data-pipeline-v2` **อย่าติ๊ก** "Add README" ให้ repo ว่างไว้
2. ในเครื่อง:
   ```bash
   git clone https://github.com/<username>/ecommerce-data-pipeline-v2.git
   cd ecommerce-data-pipeline-v2
   git switch -c phase-0-foundation
   ```

**ทำไม:** ทำงานแบบ 1 phase = 1 branch → Pull Request → merge แม้ทำคนเดียว เพราะเป็นวิธีที่ทีมจริงใช้ และ interviewer จะเห็นประวัติ PR ที่อ่านง่ายเป็นช่วงๆ

## ขั้น 2: `.gitignore` ก่อนอย่างอื่นทั้งหมด

สร้าง `.gitignore` **ก่อน** สร้าง venv หรือ `.env`

**ทำไมต้องก่อน:** repo เก่าเคย commit `venv/` และรหัสผ่านเข้าไปแล้วต้องตามลบทีหลัง การลบไฟล์ใน commit ถัดไปไม่ได้ลบออกจาก history คนอื่นยังย้อนไปดูได้ ป้องกันตั้งแต่แรกง่ายกว่ามาก

สิ่งที่ ignore แบ่งเป็น 4 กลุ่ม: ของเฉพาะเครื่อง (`venv/`, `.vscode/`), cache (`__pycache__/`), secrets (`.env`), และข้อมูลที่ดาวน์โหลดใหม่ได้ (`data/olist/`)

> ลองดู: `git status` หลังสร้าง venv ในขั้นถัดไป ต้องไม่เห็น `venv/` โผล่มา

## ขั้น 3: Python environment + pin version

```bash
python -m venv venv
source venv/bin/activate      # Windows PowerShell: venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**ทำไมต้อง pin (`pandas==3.0.5` ไม่ใช่แค่ `pandas`):** ถ้าไม่ pin วันหนึ่ง library ออกเวอร์ชันใหม่ที่เปลี่ยน behavior แล้ว pipeline พังโดยที่เราไม่ได้แก้โค้ดอะไรเลย การ pin ทำให้ "รันได้บนเครื่องผม" กลายเป็น "รันได้ทุกเครื่อง"

ตอนนี้ใส่แค่ library ที่ Phase 0 ใช้จริง ส่วน pandera, dbt, airflow ค่อยเพิ่มใน phase ของมัน

## ขั้น 4: `.env.example` กับ `.env`

```bash
cp .env.example .env
```
แล้วแก้ `POSTGRES_PASSWORD` ใน `.env` เป็นรหัสจริง (ห้ามใช้รหัสที่ใช้กับบัญชีอื่น)

**ทำไมมีสองไฟล์:** `.env.example` ถูก commit เพื่อบอกว่า "ต้องตั้งตัวแปรอะไรบ้าง" ส่วน `.env` มีค่าจริงและถูก ignore คนที่ clone ไปจะรู้ว่าต้องตั้งอะไรโดยไม่เห็นรหัสของเรา

## ขั้น 5: Postgres ใน Docker

ดู `docker-compose.yml` และ `sql/init.sql` แล้วรัน:
```bash
make up
make ps          # รอจน STATUS เป็น (healthy)
make psql        # แล้วพิมพ์  \dn  ต้องเห็น raw, audit, staging, marts   (\q เพื่อออก)
```

**แต่ละส่วนใน compose มีไว้ทำไม**
- `container_name: ecommerce_v2_postgres` และพอร์ต `5433`: ตั้งไม่ให้ชนกับโปรเจกต์เก่าที่ใช้ชื่อ `ecommerce_postgres` และพอร์ต 5432 จะได้เปิดทั้งสองตัวพร้อมกันได้
- `env_file: .env`: image ของ Postgres อ่าน `POSTGRES_USER/PASSWORD/DB` แล้วสร้าง user กับ DB ให้เอง
- `volumes: pgdata`: ข้อมูลอยู่ใน volume ไม่ได้อยู่ใน container ปิด/ลบ container ข้อมูลก็ยังอยู่
- `./sql/init.sql:/docker-entrypoint-initdb.d/...`: Postgres รันไฟล์ในโฟลเดอร์นี้ **ครั้งแรกครั้งเดียว** ตอน volume ยังว่าง (ถ้าแก้ init.sql ทีหลังต้อง `docker compose down -v` เพื่อเริ่มใหม่ ซึ่งลบข้อมูลทั้งหมด)
- `healthcheck`: บอกว่า DB "พร้อมรับ connection" จริงๆ ไม่ใช่แค่ container เปิดอยู่ Airflow ใน Phase 5 จะใช้สิ่งนี้รอ DB

**ทำไมแบ่ง 4 schema ตั้งแต่ตอนนี้:** นี่คือ layered warehouse `raw` เก็บข้อมูลตามที่เข้ามาไม่แตะต้อง ถ้า logic ข้างบนผิด เราสร้าง `staging` กับ `marts` ใหม่จาก `raw` ได้เสมอ ส่วน `audit` เก็บว่า pipeline รันเมื่อไหร่ ได้กี่แถว เสียกี่แถว

## ขั้น 6: ต่อ DB จาก Python

พิมพ์ `ingest/db.py` แล้วตามด้วย `ingest/check_db.py` จากนั้น:
```bash
make check-db
# Connected: PostgreSQL 16.x ...
# Schemas OK: ['audit', 'marts', 'raw', 'staging']
```

**จุดที่ควรสังเกตใน `db.py`**
- `require_env()` ถ้าลืมตั้งตัวแปร จะ error ทันทีพร้อมบอกวิธีแก้ ดีกว่าไป error แปลกๆ ตอนต่อ DB (หลัก *fail fast*)
- `URL.create()` แทนการต่อ string เอง เพราะถ้ารหัสมี `@` หรือ `/` string ธรรมดาจะพัง และ SQLAlchemy จะซ่อนรหัสเวลา print URL
- `pool_pre_ping=True` ตรวจ connection ก่อนใช้ ถ้า DB เพิ่ง restart จะไม่พังกลางทาง

ลองพังมันดู: comment บรรทัด `POSTGRES_PASSWORD` ใน `.env` แล้วรัน `make check-db` อ่าน error แล้วใส่กลับ

## ขั้น 7: ดึงข้อมูล Olist

โปรเจกต์ใหม่ใช้ **Olist Brazilian E-commerce** (Kaggle) แทน Online Retail ของ repo เก่า มีคำสั่งซื้อราว 100k รายการ แบ่งเป็น **9 ตาราง** (orders, order_items, payments, reviews, customers, sellers, products, geolocation, category translation) ตรงนี้ต่างจากงานเก่าที่เป็นตารางเดียว และใกล้กับระบบจริงมากกว่า เพราะต้อง join หลายตาราง

**ตั้งค่า Kaggle (ครั้งเดียว)**
1. ล็อกอิน kaggle.com → Settings → API → Create New Token
2. ใส่ค่าที่ได้ใน `.env` (ดูตัวอย่างใน `.env.example`) เป็น `KAGGLE_API_TOKEN=...` หรือถ้าได้ไฟล์ `kaggle.json` มา ให้ใช้ `KAGGLE_USERNAME` กับ `KAGGLE_KEY`
3. รัน:
   ```bash
   make download     # ได้ 9 ไฟล์ CSV ใน data/olist/
   ```

ถ้าไม่อยากใช้ token ให้เข้าหน้า dataset `olistbr/brazilian-ecommerce` บน Kaggle → Download → แตก zip ใส่ `data/olist/` แล้วรัน `make download` เพื่อเช็กว่าไฟล์ครบ (สคริปต์จะข้ามการดาวน์โหลดถ้ามีครบ 9 ไฟล์แล้ว)

**ทำไมไม่ commit ไฟล์ข้อมูล:** ไฟล์ใหญ่ทำให้ repo หนักตลอดไป (Git เก็บทุกเวอร์ชัน) และการมีสคริปต์ดาวน์โหลดทำให้รู้ว่าข้อมูลมาจากไหน (*data lineage*)

**ทำไมสคริปต์เช็กว่าไฟล์ครบ 9 ไฟล์:** ถ้าดาวน์โหลดได้ไม่ครบแล้วไปพังตอน load ใน Phase 1 จะหาสาเหตุยาก เช็กตั้งแต่ต้นทางดีกว่า (fail fast อีกครั้ง) และ **token ของ Kaggle ก็เป็น secret** ต้องอยู่ใน `.env` เท่านั้น

> ลองดู: เปิด `olist_orders_dataset.csv` แล้วหาว่าคอลัมน์ไหนเป็น key ที่ตารางอื่นใช้ join เข้ามา คำตอบจะใช้ใน Phase 1 ตอนหา "grain" ของข้อมูล

## ขั้น 8: Test + Lint

พิมพ์ `tests/test_db.py` กับ `tests/test_download_data.py` แล้ว:
```bash
make test    # 6 passed
make lint    # All checks passed!
```

**สังเกต:** test เหล่านี้ไม่ต้องมี DB หรืออินเทอร์เน็ตเลย เราใช้ `monkeypatch` ปลอม env และสร้างไฟล์ CSV ปลอมใน `tmp_path` ทำให้รันเร็วและรันใน CI ได้ ส่วน test ที่ต้องมี DB จริง (integration test) จะมาใน Phase 1-2

## ขั้น 9: README

ดู `README.md` ของผมเป็นตัวอย่าง README ที่ดีต้องตอบ 3 คำถาม: โปรเจกต์นี้คืออะไร, รันยังไง, ออกแบบแบบนี้เพราะอะไร

## ขั้น 10: Commit → PR → Merge

```bash
git status                     # ตรวจว่าไม่มี .env, venv/, data/olist/
git add .
git commit -m "Phase 0: project foundation (Docker Postgres, env config, Makefile, tests)"
git push -u origin phase-0-foundation
```
แล้วเปิด Pull Request บน GitHub เขียนสั้นๆ ว่าทำอะไรและทดสอบยังไง จากนั้น merge

**ทดสอบ Definition of Done จริง:** clone repo ไปอีกโฟลเดอร์ แล้วทำตาม Quick start ใน README ถ้าผ่านโดยไม่ต้องแก้อะไร Phase 0 เสร็จ

---

## คำถามทบทวน (ลองตอบเองก่อนสัมภาษณ์)
1. ถ้าเผลอ commit `.env` ไปแล้ว ควรทำอะไรบ้าง (คำใบ้: ลบไฟล์อย่างเดียวพอไหม)
2. `docker compose down` กับ `docker compose down -v` ต่างกันยังไง
3. ทำไม `init.sql` ใช้ `CREATE SCHEMA IF NOT EXISTS`
4. container ขึ้นสถานะ running แต่ Python ยังต่อไม่ได้ เป็นไปได้เพราะอะไร
5. ทำไมต้องแยก schema `raw` ออกจาก `marts`
