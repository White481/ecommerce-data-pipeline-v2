"""Local lakehouse: Delta tables in data/lake/ (Phase 7).

  python -m ingest.lake --date 2017-11-24   load one landing file into bronze
  python -m ingest.lake --all               load every landing file

Bronze keeps each file exactly as it arrived: every value is text, nothing is
cleaned or rejected. One landing file = one partition = one Delta commit.
"""

import argparse
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
from deltalake import write_deltalake

from ingest.load_raw import check_header, read_csv_as_text, read_header
from ingest.tables import TABLES_BY_NAME

LANDING = Path("data/landing/orders")
BRONZE = Path("data/lake/bronze/orders")
SPEC = TABLES_BY_NAME["orders"]

# Fixed schema: a day where some column is empty must not change the types
SCHEMA = pa.schema(
    [pa.field(c, pa.string()) for c in SPEC.columns]
    + [
        pa.field("batch_date", pa.date32()),
        pa.field("_source_file", pa.string()),
        pa.field("_loaded_at", pa.timestamp("us", tz="UTC")),
    ]
)


def load_bronze_day(day: date, landing: Path = LANDING, bronze: Path = BRONZE) -> int | None:
    """Replace one day's partition. Returns rows written, or None if there is no file."""
    path = landing / f"{day.isoformat()}.csv"
    if not path.exists():
        return None
    check_header(SPEC, read_header(path))
    df = read_csv_as_text(path)

    columns = {c: df[c].tolist() for c in SPEC.columns}
    columns["batch_date"] = [day] * len(df)
    columns["_source_file"] = [path.name] * len(df)
    columns["_loaded_at"] = [datetime.now(UTC)] * len(df)

    # Replace the day instead of appending: Airflow retries, and an append
    # would store the same orders twice. Other days are not touched.
    write_deltalake(
        bronze,
        pa.table(columns, schema=SCHEMA),
        mode="overwrite",
        predicate=f"batch_date = '{day.isoformat()}'",
        partition_by=["batch_date"],
    )
    return len(df)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date", type=date.fromisoformat)
    group.add_argument("--all", action="store_true")
    args = parser.parse_args(argv)

    if args.date:
        rows = load_bronze_day(args.date)
        print(f"{args.date}  " + ("skipped (no file)" if rows is None else f"bronze rows={rows}"))
        return 0

    days = sorted(date.fromisoformat(p.stem) for p in LANDING.glob("*.csv"))
    if not days:
        print(f"No files in {LANDING}. Run `python -m ingest.split_batches` first.")
        return 1
    total = sum(load_bronze_day(day) or 0 for day in days)
    print(f"bronze: {len(days)} days, {total:,} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
