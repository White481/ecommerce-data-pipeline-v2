"""Incremental loader for orders: one daily landing file at a time.

  python -m ingest.run --date 2017-11-24   load one day (Airflow passes {{ ds }})
  python -m ingest.run --since-last        catch up from the watermark to today's file

Incremental here is SIMULATED from historical data (see ingest/split_batches.py).
"""

import argparse
import sys
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

from sqlalchemy import text

from ingest.db import get_engine
from ingest.load_raw import LoadResult, load_table
from ingest.tables import TABLES_BY_NAME

LANDING = Path("data/landing")
FIRST_DAY = date(2016, 9, 4)  # used when the table is still empty
SPEC = TABLES_BY_NAME["orders"]


def get_watermark(engine) -> date | None:
    """Latest purchase day already in raw.orders, or None if the table is empty."""
    with engine.connect() as conn:
        return conn.execute(
            text("SELECT max(order_purchase_timestamp)::date FROM raw.orders")
        ).scalar()


def load_day(engine, day: date) -> LoadResult | None:
    """Load one day's file. Returns None (skipped) when there is no file for that day."""
    spec = replace(SPEC, file=f"orders/{day.isoformat()}.csv")
    if not (LANDING / spec.file).exists():                          # (1)
        return None
    return load_table(engine, spec, LANDING)


def days_to_load(watermark: date | None, last_day: date) -> list[date]:
    """From the watermark day (re-load it: late rows) up to last_day."""
    start = watermark if watermark else FIRST_DAY                      # (2)
    n = (last_day - start).days
    return [start + timedelta(days=i) for i in range(n + 1)]   # (3)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date", type=date.fromisoformat)
    group.add_argument("--since-last", action="store_true")
    parser.add_argument("--until", type=date.fromisoformat, default=date(2018, 10, 17))
    args = parser.parse_args(argv)

    engine = get_engine()
    days = [args.date] if args.date else days_to_load(get_watermark(engine), args.until)

    failed = 0
    for day in days:
        r = load_day(engine, day)
        if r is None:
            print(f"{day}  skipped (no file)")
            continue
        print(f"{day}  {r.status:<8} read={r.rows_read:<5} ins={r.rows_inserted:<5} "
              f"upd={r.rows_updated:<5} same={r.rows_unchanged}")
        if r.status == "failed":                                       # (4)
            failed += 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())