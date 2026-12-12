# E-commerce Data Pipeline — Roadmap แบบ End-to-End

เอกสารนี้คือแผนยกระดับ `e_commerce_de_project` จาก "สคริปต์โหลดข้อมูล" ให้เป็น **data pipeline ระดับ production-like** ที่ใช้ tool DE จริง และเล่าในสัมภาษณ์ DE intern ได้

> **หลักคิดของทั้งโปรเจกต์:** DE ไม่ได้วัดกันที่ SQL สวยหรือ dashboard สวย แต่วัดว่า pipeline *เชื่อถือได้* ไหม คือรันซ้ำได้, ล้มแล้วกู้ได้, ข้อมูลเสียถูกจับได้, และทำงานเองโดยไม่ต้องมีคนกดรัน

---

## 1. เป้าหมายและสิ่งที่ได้เมื่อจบ

| ก่อน (ตอนนี้) | หลัง (เป้าหมาย) |
|---|---|
| รันสคริปต์ด้วยมือ | Airflow รันตาม schedule เอง |
| รันซ้ำแล้วข้อมูลซ้ำ | Idempotent (upsert) รันกี่รอบผลเท่าเดิม |
| โหลดทั้งก้อนทุกครั้ง | Incremental loading ตาม watermark / logical date |
| clean ครั้งเดียวตอนเตรียม CSV | Data quality checks ทุก batch + เก็บแถวที่ถูกปฏิเสธ |
| SQL สร้างตารางด้วยมือ | dbt (staging → marts) พร้อม tests และ lineage |
| ไม่มี CI | GitHub Actions รัน lint + test ทุก push |
| ดูผลผ่าน SQL | Metabase dashboard + FastAPI (read-only role) |

## 2. สถาปัตยกรรมเป้าหมาย

```
Online Retail CSV (ข้อมูลเดิมที่ clean แล้ว)
        │  ingest/split_batches.py   (จำลองว่าข้อมูลเข้ามารายวัน)
        ▼
data/landing/YYYY-MM-DD.csv          (Phase 8: Parquet บน MinIO)
        │
        │   Airflow DAG  (@daily, catchup, retries)
        ▼
 ┌────────────┐   ┌──────────────┐   ┌──────────────────┐
 │  extract   │ → │  validate    │ → │  load_raw        │
 │            │   │  (pandera)   │   │  (upsert)        │
 └────────────┘   └──────┬───────┘   └────────┬─────────┘
                         │ แถวเสีย              │
                         ▼                      ▼
              audit.rejected_rows       raw.online_retail
              audit.pipeline_runs                │
                                                 ▼   dbt build
                                    staging.stg_online_retail
                                                 │
                                                 ▼
                        marts: dim_customer, dim_product, dim_date, fact_sales
                                                 │
                              ┌──────────────────┴─────────────────┐
                          Metabase                    FastAPI / Text-to-SQL agent
                                                      (ใช้ read-only role)
```

## 3. Tool ที่จะได้ใช้

| Tool | ใช้ทำอะไร | Phase |
|---|---|---|
| Docker Compose | รันทุก service ให้ reproducible | 0, 5, 7 |
| PostgreSQL 16 | warehouse (มีอยู่แล้ว) | ทุก phase |
| pandas + SQLAlchemy | extract / load | 1 |
| pandera | data validation ฝั่ง Python | 2 |
| pytest | unit + integration test | 2 |
| dbt-core + dbt-postgres | transform, test, docs, lineage | 4 |
| Apache Airflow | orchestration | 5 |
| GitHub Actions + ruff | CI, lint | 6 |
| Metabase | BI dashboard | 7 |
| MinIO + Parquet (optional) | จำลอง data lake แบบ S3 | 8 |
| Makefile | สั่งงานด้วยคำสั่งสั้นๆ | 0 |

## 4. โครงสร้างโฟลเดอร์เป้าหมาย

```
e_commerce_de_project/
├── .github/workflows/ci.yml
├── .env.example
├── .gitignore
├── Makefile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── data/
│   ├── cleaned_online_retail.csv
│   └── landing/                  # สร้างจาก split_batches.py (ไม่ commit)
├── ingest/
│   ├── split_batches.py
│   ├── validate.py
│   ├── load_raw.py
│   └── run.py                    # CLI: setup / load --date / load --since-last
├── sql/
│   └── init.sql                  # schema raw, audit + ตาราง
├── dags/
│   └── ecommerce_daily.py
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/staging/
│   ├── models/marts/
│   └── tests/
├── analyses/
│   └── analysis_queries.sql      # ย้ายมาจาก models/
└── tests/
    ├── test_validate.py
    └── test_load_idempotent.py
```

---

## Phase 0 — เตรียมรากฐาน (≈ 0.5–1 วัน)

**ทำอะไร**
- [ ] ทำ `.gitignore`: `venv/`, `.env`, `data/landing/`, `__pycache__/`, `dbt_project/target/`, `logs/`
- [ ] ถ้าเคย commit `venv/` ไปแล้ว: `git rm -r --cached venv`
- [ ] ย้ายรหัสผ่าน DB ไป `.env` และทำ `.env.example` (ไม่มีค่าจริง)
- [ ] pin version ใน `requirements.txt`
- [ ] ทำ `Makefile` ให้คำสั่งหลักสั้นลง
- [ ] ทำงานแบบ **1 phase = 1 feature branch → Pull Request → merge** แม้ทำคนเดียว (ฝึก Git workflow)

```dotenv
# .env.example
POSTGRES_USER=your_user
POSTGRES_PASSWORD=change_me
POSTGRES_DB=ecommerce
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
```

```make
up:    ; docker compose up -d
down:  ; docker compose down
split: ; python -m ingest.split_batches
load:  ; python -m ingest.run load --since-last
test:  ; pytest -q
lint:  ; ruff check .
```

**Definition of Done:** clone repo ใหม่ → `cp .env.example .env` → `make up` แล้วใช้งานได้

**แนวคิดที่ต้องเข้าใจ:** *Reproducibility* — คนอื่น (หรือ interviewer) ต้องรันโปรเจกต์คุณบนเครื่องเขาได้ และ *secrets* ห้ามอยู่ใน Git เพราะ history ลบยาก

---

## Phase 1 — Idempotent load + Audit (≈ 2–3 วัน) ⭐ สำคัญที่สุด

**เป้าหมาย:** รัน pipeline กี่รอบก็ได้ข้อมูลเท่าเดิม

### 1.1 หา "grain" ของข้อมูลก่อน
ตอบให้ได้ว่า *1 แถวใน fact = อะไร* แล้ว key ที่ไม่ซ้ำคืออะไร ลองเช็ก:

```sql
SELECT invoice_no, stock_code, COUNT(*)
FROM fact_sales            -- หรือจาก CSV ที่โหลดชั่วคราว
GROUP BY 1, 2
HAVING COUNT(*) > 1
LIMIT 20;
```

ใน Online Retail, `invoice_no + stock_code` มักไม่ unique (invoice เดียวมีสินค้าเดิมหลายบรรทัดได้) วิธีแก้คือสร้าง `line_id` ที่ deterministic ใน `split_batches.py` เช่น `invoice_no` + เลขลำดับบรรทัดภายใน invoice

> ข้อจำกัดที่ต้องเขียนใน README: `line_id` อิงลำดับแถวในไฟล์ ถ้าลำดับเปลี่ยน key จะเปลี่ยน (ยอมรับได้เพราะ dataset นิ่ง)

### 1.2 สร้าง raw layer + audit tables

```sql
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS raw.online_retail (
    line_id      TEXT PRIMARY KEY,
    invoice_no   TEXT NOT NULL,
    stock_code   TEXT NOT NULL,
    description  TEXT,
    quantity     INTEGER NOT NULL,
    invoice_date TIMESTAMP NOT NULL,
    unit_price   NUMERIC(10,2) NOT NULL,
    customer_id  INTEGER,
    country      TEXT NOT NULL,
    batch_date   DATE NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id        BIGSERIAL PRIMARY KEY,
    batch_date    DATE NOT NULL,
    rows_read     INTEGER,
    rows_rejected INTEGER,
    rows_loaded   INTEGER,
    status        TEXT NOT NULL,        -- success / failed / skipped
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit.rejected_rows (
    id          BIGSERIAL PRIMARY KEY,
    batch_date  DATE NOT NULL,
    line_id     TEXT,
    reason      TEXT NOT NULL,
    payload     JSONB,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 1.3 โหลดแบบ upsert ผ่าน temp table
แทน `to_sql(if_exists="append")` ให้โหลดเข้าตารางชั่วคราวก่อน แล้ว merge ใน transaction เดียว:

```python
from sqlalchemy import text

df.to_sql("_tmp_batch", engine, schema="raw", if_exists="replace", index=False)

with engine.begin() as conn:   # transaction: สำเร็จทั้งหมดหรือไม่มีอะไรเปลี่ยนเลย
    conn.execute(text("""
        INSERT INTO raw.online_retail
            (line_id, invoice_no, stock_code, description, quantity,
             invoice_date, unit_price, customer_id, country, batch_date)
        SELECT line_id, invoice_no, stock_code, description, quantity,
               invoice_date, unit_price, customer_id, country, batch_date
        FROM raw._tmp_batch
        ON CONFLICT (line_id) DO UPDATE SET
            quantity     = EXCLUDED.quantity,
            unit_price   = EXCLUDED.unit_price,
            description  = EXCLUDED.description,
            customer_id  = EXCLUDED.customer_id,
            country      = EXCLUDED.country,
            loaded_at    = now()
    """))
    conn.execute(text("DROP TABLE raw._tmp_batch"))
```

### 1.4 บันทึก audit
ทุกครั้งที่รัน เขียน 1 แถวลง `audit.pipeline_runs` (อ่านกี่แถว / ปฏิเสธกี่แถว / โหลดกี่แถว / สถานะ)

**Definition of Done**
- [ ] รัน load 2 รอบติดกัน → `SELECT COUNT(*)` เท่าเดิม
- [ ] ลบข้อมูล 3 วันท้ายแล้วรันใหม่ → ข้อมูลกลับมาครบ
- [ ] มี integration test ที่ทำสองข้อบนไว้ (`tests/test_load_idempotent.py`)

**แนวคิดที่ต้องเข้าใจ**
- **Idempotency:** ผลของการรัน N ครั้ง = ผลของการรัน 1 ครั้ง จำเป็นเพราะ retry/backfill เป็นเรื่องปกติ
- **Grain:** ระดับรายละเอียดของ 1 แถวใน fact ผิด grain = ตัวเลขทั้ง warehouse ผิด
- **Upsert (`ON CONFLICT`):** insert ถ้ายังไม่มี, update ถ้ามีแล้ว
- **Transaction / atomicity:** `engine.begin()` ทำให้ล้มกลางทางแล้วไม่เหลือข้อมูลครึ่งๆ กลางๆ
- **Raw layer:** เก็บข้อมูลก่อนแปลงไว้ ถ้า logic แปลงผิดก็คำนวณใหม่ได้โดยไม่ต้องดึงต้นทางซ้ำ

---

## Phase 2 — Data Quality + Tests (≈ 2 วัน)

**เป้าหมาย:** ข้อมูลเสียถูกจับก่อนเข้า warehouse และรู้ว่าทิ้งไปเท่าไหร่เพราะอะไร

### 2.1 เขียน schema ด้วย pandera

```python
import pandera as pa
from pandera import Column, Check, DataFrameSchema

schema = DataFrameSchema(
    {
        "line_id":      Column(str, nullable=False, unique=True),
        "invoice_no":   Column(str, nullable=False),
        "stock_code":   Column(str, nullable=False),
        "quantity":     Column(int, nullable=False),
        "unit_price":   Column(float, Check.gt(0), nullable=False),
        "invoice_date": Column("datetime64[ns]", nullable=False),
        "customer_id":  Column(float, nullable=True),
        "country":      Column(str, nullable=False),
    },
    checks=Check(
        lambda df: ~df["invoice_no"].str.startswith("C") | (df["quantity"] < 0),
        error="invoice ที่ขึ้นต้นด้วย C (return) ต้องมี quantity < 0",
    ),
    coerce=True,
)
```

### 2.2 แยกแถวดี/แถวเสีย แทนที่จะล้มทั้ง batch

```python
try:
    schema.validate(df, lazy=True)          # lazy=True = เก็บ error ทั้งหมด ไม่หยุดที่ตัวแรก
    good, bad = df, df.iloc[0:0]
except pa.errors.SchemaErrors as err:
    bad_idx = err.failure_cases["index"].dropna().unique()
    bad = df.loc[bad_idx]
    good = df.drop(index=bad_idx)
```

(ตรวจรายละเอียด API ตามเวอร์ชัน pandera ที่ติดตั้ง และจำไว้ว่าความล้มเหลวระดับ column บางแบบไม่มี index)

แถวใน `bad` ให้เขียนลง `audit.rejected_rows` พร้อม `reason`

### 2.3 Circuit breaker
ถ้าอัตราแถวเสียเกินเกณฑ์ (เช่น > 5% ของ batch) ให้ **fail task** แทนที่จะโหลดต่อเงียบๆ เพราะอาจแปลว่าต้นทางเปลี่ยน format

### 2.4 pytest
- unit test ของ `validate.py`: แถวดีผ่าน, แถวเสียแต่ละแบบถูกปฏิเสธ (price ≤ 0, quantity ผิดเครื่องหมายกับ `C`, วันที่ว่าง, line_id ซ้ำ)
- integration test: โหลดซ้ำแล้ว count เท่าเดิม (จาก Phase 1)

**Definition of Done:** `pytest -q` ผ่าน, log พิมพ์สรุป "read / rejected / loaded" ทุก batch

**แนวคิดที่ต้องเข้าใจ**
- ข้อมูลจากภายนอกห้ามเชื่อทันที ("garbage in, garbage out")
- Validate ตั้งแต่ขาเข้า ถูกกว่าไปไล่แก้ตอน dashboard เพี้ยน
- **Quarantine pattern:** เก็บแถวเสียไว้ตรวจทีหลัง ไม่ทิ้งเงียบๆ
- Data quality มี 2 ชั้น: ฝั่ง Python (pandera) ก่อนโหลด และฝั่ง warehouse (dbt tests ใน Phase 4)

---

## Phase 3 — Incremental Loading (จำลอง) (≈ 1–2 วัน)

**ปัญหา:** Online Retail เป็น CSV ที่ไม่มีข้อมูลใหม่เข้ามา จึงต้องจำลองให้ข้อมูลทยอยเข้า

**ทำอะไร**
- [ ] `ingest/split_batches.py`: แบ่ง CSV เป็นไฟล์ต่อวันตาม `invoice_date` → `data/landing/2010-12-01.csv` ฯลฯ (ครอบคลุมประมาณ 1 ปี)
- [ ] `ingest/run.py` รองรับ 2 โหมด:
  - `load --date 2010-12-01` โหลดวันเดียว (Airflow จะส่ง `{{ ds }}` มาให้)
  - `load --since-last` ดู watermark แล้วโหลดวันที่ยังไม่มี
- [ ] ไม่มีไฟล์ของวันนั้น (เช่น วันที่ไม่มี transaction) → บันทึก `status = 'skipped'` แล้วจบแบบไม่ error

```sql
-- watermark: วันล่าสุดที่โหลดแล้ว
SELECT COALESCE(MAX(batch_date), DATE '2010-11-30') FROM raw.online_retail;
```

โหมด `--since-last` ให้ **โหลดวัน watermark ซ้ำด้วย** เผื่อข้อมูลวันนั้นมาไม่ครบหรือถูกแก้ (upsert จะทับให้เอง)

**Definition of Done**
- [ ] โหลด 5 วัน → รันซ้ำ → count เท่าเดิม
- [ ] ลบ 3 วันท้าย → `--since-last` → ตามทันเอง
- [ ] README ระบุตรงๆ ว่า "incremental ในโปรเจกต์นี้เป็นการจำลองจาก historical data"

**แนวคิดที่ต้องเข้าใจ**
- **Full load vs incremental load:** โหลดทั้งหมดทุกครั้งแพงและช้าเมื่อข้อมูลโต
- **Watermark:** ตัวชี้ว่าประมวลผลถึงไหนแล้ว
- **Late-arriving data:** ข้อมูลที่มาช้า/ถูกแก้ภายหลัง จึงต้องอ่านทับช่วงท้ายเสมอ
- **Backfill:** การรันย้อนหลังเพื่อเติมข้อมูลที่ขาด (จะได้ใช้จริงใน Phase 5)

---

## Phase 4 — dbt: Transform Layer (≈ 3–4 วัน)

**เป้าหมาย:** ย้ายการสร้าง star schema จาก `create_tables.sql` มาเป็น dbt models พร้อม tests

**ทำอะไร**
- [ ] ติดตั้ง `dbt-core` + `dbt-postgres`, สร้าง `dbt_project/`, ตั้ง `profiles.yml` ให้อ่านค่าจาก environment variables
- [ ] แบ่ง 2 layer: **staging** (ทำความสะอาดแบบ 1:1 กับ raw) และ **marts** (star schema)
- [ ] ประกาศ `source('raw', 'online_retail')` พร้อม freshness ถ้าต้องการ
- [ ] เขียน tests ใน `schema.yml`
- [ ] `dbt docs generate && dbt docs serve` แล้วแคปภาพ **lineage graph** ใส่ README

```sql
-- models/staging/stg_online_retail.sql
select
    line_id,
    invoice_no,
    stock_code,
    trim(description)         as product_description,
    quantity,
    invoice_date              as invoiced_at,
    unit_price,
    customer_id,
    country,
    invoice_no like 'C%'      as is_return,
    loaded_at
from {{ source('raw', 'online_retail') }}
```

```sql
-- models/marts/fact_sales.sql
{{ config(materialized='incremental', unique_key='line_id') }}

select
    line_id,
    invoice_no,
    customer_id,
    stock_code,
    invoiced_at::date                 as date_id,
    quantity,
    unit_price,
    quantity * unit_price             as total_amount,
    is_return,
    loaded_at
from {{ ref('stg_online_retail') }}

{% if is_incremental() %}
where loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}
```

```yaml
# models/marts/schema.yml (ตัวอย่าง)
version: 2
models:
  - name: fact_sales
    columns:
      - name: line_id
        tests: [unique, not_null]
      - name: customer_id
        tests:
          - relationships:
              to: ref('dim_customer')
              field: customer_id
      - name: is_return
        tests:
          - accepted_values:
              values: [true, false]
```

**จุดที่ต้องตัดสินใจและเขียนลง README:** แถวที่ `customer_id` ว่างจะทำอย่างไร (ตัดทิ้ง หรือเก็บเป็น customer "unknown")

**Definition of Done**
- [ ] `dbt build` ผ่าน (models + tests)
- [ ] **Reconciliation:** ผลรวม `total_amount` และจำนวนแถวของ fact ใหม่ตรงกับ warehouse เดิม (หรืออธิบายส่วนต่างได้)
- [ ] มีภาพ lineage ใน README

**แนวคิดที่ต้องเข้าใจ**
- **ETL vs ELT:** ELT โหลดข้อมูลดิบเข้า warehouse ก่อน แล้วแปลงด้วย SQL ข้างใน (dbt ทำส่วน T)
- **Layered modeling:** raw → staging → marts แต่ละชั้นมีหน้าที่เดียว
- **Incremental model:** ประมวลผลเฉพาะข้อมูลใหม่ ไม่สร้างตารางใหม่ทั้งหมด
- **Tests as code:** ข้อตกลงของข้อมูล (unique, not null, FK) ถูกเขียนเป็นโค้ดและรันอัตโนมัติ
- **Lineage:** รู้ว่าคอลัมน์หนึ่งมาจากตารางไหนผ่านอะไรมาบ้าง

---

## Phase 5 — Airflow Orchestration (≈ 3–4 วัน)

**เป้าหมาย:** ให้ทั้ง pipeline รันเองตาม schedule และ backfill ย้อนหลังได้

**ทำอะไร**
- [ ] เพิ่ม Airflow ใน `docker-compose.yml` (pin version ของ image, ใช้โหมด `standalone` เพื่อการเรียนรู้) mount โฟลเดอร์ `dags/`, `ingest/`, `dbt_project/`
- [ ] เขียน DAG: `setup → ingest → dbt_build → notify`
- [ ] ตั้ง `catchup=True` เพื่อให้ Airflow ไล่รันย้อนหลังจาก `start_date` และใช้ `{{ ds }}` เป็นวันของ batch
- [ ] `retries=2`, `max_active_runs=1`
- [ ] (ทางเลือก) `notify` ส่งสรุปไป Discord/LINE webhook

```python
# dags/ecommerce_daily.py
from datetime import datetime, timedelta

# Airflow 2.x ใช้ import แบบนี้; Airflow 3.x ย้ายไป airflow.sdk และ
# airflow.providers.standard.* — ให้ดู docs ของเวอร์ชันที่ pin ไว้
from airflow.decorators import dag
from airflow.operators.bash import BashOperator


@dag(
    schedule="@daily",
    start_date=datetime(2010, 12, 1),
    end_date=datetime(2011, 12, 10),      # ปรับให้ตรงวันสุดท้ายของ dataset
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ecommerce"],
)
def ecommerce_daily():
    setup = BashOperator(
        task_id="setup",
        bash_command="python -m ingest.run setup",
    )
    ingest = BashOperator(
        task_id="ingest",
        bash_command="python -m ingest.run load --date {{ ds }}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/airflow/dbt_project && dbt build",
    )
    notify = BashOperator(
        task_id="notify",
        bash_command="python -m ingest.run notify --date {{ ds }}",
        trigger_rule="all_done",
    )

    setup >> ingest >> dbt_build >> notify


ecommerce_daily()
```

> ถ้ายังไม่พร้อมใช้ dbt ให้ใช้ SQL transform เดิมแทนใน task `dbt_build` ไปก่อน แล้วค่อยสลับเมื่อทำ Phase 4 เสร็จ

**Definition of Done**
- [ ] Backfill 1 เดือนสำเร็จ แคปภาพ Graph view และรายการ run สีเขียว
- [ ] จงใจให้ task ล้มกลางทาง (เช่น หยุด container) แล้ว clear/rerun → ข้อมูลไม่ซ้ำ ไม่ขาด
- [ ] วันที่ไม่มีไฟล์ถูก skip โดยไม่ทำให้ DAG แดง

**แนวคิดที่ต้องเข้าใจ**
- **DAG:** กราฟงานที่มีทิศทางและไม่วนกลับ กำหนดลำดับพึ่งพากันของ task
- **Logical date (`{{ ds }}`):** วันที่ของ *ข้อมูล* ที่ run นั้นรับผิดชอบ ไม่ใช่เวลาที่รันจริง จึง backfill ได้ถูกต้อง
- **Catchup / backfill** จะปลอดภัยก็ต่อเมื่อ task เป็น idempotent (เห็นไหมว่าทำไม Phase 1 สำคัญ)
- **Retries, trigger rules, max_active_runs:** ควบคุมความล้มเหลวและการแข่งกันเขียนข้อมูล
- **อย่าส่งข้อมูลก้อนใหญ่ผ่าน XCom** ส่งแค่ path/metadata
- ข้อจำกัดที่ต้องเขียนใน README: Airflow แบบ standalone เหมาะกับการเรียนรู้ ไม่ใช่ production

---

## Phase 6 — CI ด้วย GitHub Actions (≈ 1 วัน)

```yaml
# .github/workflows/ci.yml
name: ci
on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env:
          POSTGRES_USER: ci
          POSTGRES_PASSWORD: ci
          POSTGRES_DB: ecommerce
        ports: ["5432:5432"]
        options: >-
          --health-cmd "pg_isready -U ci"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 10
    env:
      POSTGRES_USER: ci
      POSTGRES_PASSWORD: ci
      POSTGRES_DB: ecommerce
      POSTGRES_HOST: localhost
      POSTGRES_PORT: "5432"
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: pip install -r requirements.txt
      - run: ruff check .
      - run: pytest -q
```

**Definition of Done:** push แล้วเห็นเครื่องหมายเขียว, ใส่ CI badge ใน README (ทางเลือกเพิ่ม: รัน `dbt build` ใน CI ด้วย)

**แนวคิดที่ต้องเข้าใจ:** CI คือการตรวจโค้ดอัตโนมัติทุกครั้งที่เปลี่ยน ทำให้ merge โดยไม่พังของเดิม (*regression*) และ service container ทำให้ test ต่อ database จริงได้

---

## Phase 7 — Serving: Metabase + Read-only Role (≈ 2 วัน)

**ทำอะไร**
- [ ] เพิ่ม Metabase ใน Docker Compose เชื่อมกับ schema `marts`
- [ ] ทำ dashboard 4–5 กราฟ: revenue รายเดือน, top products, top countries, return rate, repeat-customer rate
- [ ] สร้าง **read-only role** สำหรับ consumer ทุกตัว (Metabase, FastAPI, Text-to-SQL agent)

```sql
CREATE ROLE analyst_ro LOGIN PASSWORD 'change_me';
GRANT USAGE ON SCHEMA marts TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO analyst_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO analyst_ro;
```

- [ ] (ต่อยอด) FastAPI endpoints อ่านจาก `marts` ด้วย role นี้ แล้วให้ Text-to-SQL agent ใช้ role เดียวกัน

**แนวคิดที่ต้องเข้าใจ:** *Least privilege* — SQL ที่ LLM สร้างต้องรันด้วยสิทธิ์ที่ทำได้แค่ `SELECT` บน marts เพื่อไม่ให้ prompt ผิดพลาด (หรือโดน injection) แล้วลบหรือแก้ข้อมูลได้ และ BI/API ไม่ควรแตะ raw layer

---

## Phase 8 (ทางเลือก) — Data Lake ด้วย MinIO + Parquet (≈ 2–3 วัน)

เหมาะถ้ามีเวลา และเชื่อมกับ roadmap AWS ของคุณ

- [ ] เพิ่ม MinIO (S3-compatible) ใน Docker Compose
- [ ] เปลี่ยน landing เป็น **Parquet** แบ่ง partition `landing/date=YYYY-MM-DD/`
- [ ] ให้ ingest อ่านผ่าน S3 API (`s3fs`/`boto3`) จะย้ายไป AWS S3 จริงได้แทบไม่ต้องแก้โค้ด

**แนวคิดที่ต้องเข้าใจ**
- **Columnar format (Parquet):** อ่านเฉพาะคอลัมน์ที่ต้องใช้ บีบอัดดีกว่า CSV
- **Partitioning:** แบ่งข้อมูลตามคีย์ (เช่น วันที่) เพื่อให้อ่านเฉพาะส่วนที่ต้องการ
- **Data lake vs warehouse:** เก็บไฟล์ดิบถูกและยืดหยุ่น vs เก็บข้อมูลที่จัดโครงสร้างไว้ query
- **Medallion architecture:** landing = bronze, raw/staging = silver, marts = gold

---

## Phase 9 — README และ Resume (≈ 1 วัน)

### โครง README
1. Overview + ภาพสถาปัตยกรรม
2. How it works (ขั้นตอนของ DAG)
3. Incremental loading
4. Design choices (idempotency, data quality, layering)
5. Data model + lineage graph จาก dbt
6. Run it (คำสั่งตั้งแต่ `git clone`)
7. **What I ran into** (ปัญหาจริงที่เจอ และวิธีแก้)
8. **Limitations** (Airflow standalone, incremental เป็นการจำลอง, ฯลฯ)
9. Future work

> ส่วนที่ 7–8 คือสิ่งที่ผู้สัมภาษณ์ชอบ เพราะแสดงว่าคุณเข้าใจงานตัวเองลึก และตอบคำถาม "ถ้าข้อมูลโตขึ้นล่ะ" ได้

### ตัวอย่าง bullet สำหรับ Resume (ใส่ตัวเลขจริงหลังทำเสร็จเท่านั้น)
- Built an end-to-end batch data pipeline (Airflow, dbt, PostgreSQL, Docker) that loads ~400K retail transactions into a star schema, with idempotent upserts and incremental daily loads that make reruns and backfills safe.
- Implemented data quality gates (pandera, dbt tests) with a rejected-rows audit table and a failure threshold; added pytest and GitHub Actions CI.
- Exposed the warehouse through Metabase and a read-only role used by a FastAPI service and a Text-to-SQL agent.

---

## 5. ตารางเวลาโดยประมาณ

(1 "วัน" ≈ 3–4 ชั่วโมงโฟกัส)

| Phase | เรื่อง | เวลา | ความสำคัญ |
|---|---|---|---|
| 0 | รากฐาน, `.env`, Makefile | 0.5–1 วัน | จำเป็น |
| 1 | Idempotent load + audit | 2–3 วัน | จำเป็น ⭐ |
| 2 | Data quality + tests | 2 วัน | จำเป็น |
| 3 | Incremental (จำลอง) | 1–2 วัน | จำเป็น |
| 4 | dbt | 3–4 วัน | สูง |
| 5 | Airflow | 3–4 วัน | จำเป็น ⭐ |
| 6 | CI | 1 วัน | สูง |
| 7 | Metabase + read-only role | 2 วัน | กลาง |
| 8 | MinIO + Parquet | 2–3 วัน | ทางเลือก |
| 9 | README + Resume | 1 วัน | จำเป็น |

รวมโดยไม่นับ Phase 8 ประมาณ **60 ชั่วโมง** (≈ 6 สัปดาห์ ถ้าทำสัปดาห์ละ ~10 ชม.)

**ถ้าเวลาไม่พอ (เวอร์ชัน MVP):** ทำ Phase 0 → 1 → 2 → 3 → 5 → 9 โดยใช้ SQL transform เดิมแทน dbt ได้ก่อน แล้วค่อยกลับมาทำ Phase 4 และ 6 ทีหลัง แค่นี้ก็เป็น pipeline ที่เล่าได้ครบ ingest → validate → load → schedule

## 6. คำถามที่ควรตอบได้ในสัมภาษณ์

1. Idempotent คืออะไร และโปรเจกต์คุณทำให้เป็นอย่างไร
2. Grain ของ `fact_sales` คืออะไร ทำไม `invoice_no + stock_code` ไม่พอ
3. ทำไมต้องมี raw layer แยกจาก marts
4. Full load กับ incremental load ต่างกันอย่างไร และ watermark คืออะไร
5. `catchup` / backfill ใน Airflow ทำงานอย่างไร ทำไมต้อง idempotent ก่อน
6. ถ้า task ล้มกลางทาง ข้อมูลจะเป็นอย่างไร (transaction, retry)
7. ถ้าข้อมูลต้นทางเปลี่ยน format จะรู้ได้อย่างไร (validation, circuit breaker)
8. ETL กับ ELT ต่างกันอย่างไร dbt อยู่ตรงไหน
9. ถ้าข้อมูลโตเป็น 100 เท่า จะปรับอะไร (partitioning, incremental models, ย้ายไป cloud warehouse)
10. ทำไม agent/API ต้องใช้ read-only role

## 7. วิธีทำงานให้ได้ผล

- ทำ **ทีละ Phase** บน feature branch, commit เล็กๆ บ่อยๆ
- ทุก Phase จบเมื่อผ่าน **Definition of Done** ครบ ไม่ใช่เมื่อ "โค้ดรันได้"
- จดปัญหาที่เจอไว้ตลอด จะกลายเป็นหัวข้อ "What I ran into" ใน README
- ก่อนเริ่มแต่ละ Phase ให้อ่านหัวข้อ "แนวคิดที่ต้องเข้าใจ" และลองอธิบายด้วยคำพูดตัวเอง ถ้าอธิบายไม่ได้ให้ถามก่อนลงมือ
