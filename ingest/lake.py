"""Local lakehouse: Delta tables in data/lake/ (Phase 7).

  python -m ingest.lake --date 2017-11-24   landing -> bronze -> silver for one day
  python -m ingest.lake --all               the same for every landing file

Bronze keeps each file exactly as it arrived: every value is text, nothing is
cleaned or rejected. One landing file = one partition = one Delta commit.

Silver holds one typed row per order. Rows must pass the same pandera rules as
the Postgres load; bad rows go to a quarantine table with the reason.
"""

import argparse
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from ingest.load_raw import (
    MAX_REJECT_RATE,
    LoadError,
    check_header,
    read_csv_as_text,
    read_header,
    reject_rate,
)
from ingest.tables import TABLES_BY_NAME
from ingest.validate import RULES, TS, split_good_bad, type_schema

LANDING = Path("data/landing/orders")
BRONZE = Path("data/lake/bronze/orders")
SILVER = Path("data/lake/silver/orders")
QUARANTINE = Path("data/lake/quarantine/orders")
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

SILVER_SCHEMA = pa.schema(
    [
        pa.field(c, pa.timestamp("us") if RULES[SPEC.name][c].dtype == TS else pa.string())
        for c in SPEC.columns
    ]
    + [pa.field("batch_date", pa.date32())]
)
QUARANTINE_SCHEMA = pa.schema(
    [pa.field(c, pa.string()) for c in SPEC.columns]
    + [pa.field("batch_date", pa.date32()), pa.field("reason", pa.string())]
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


def merge_silver(
    day: date | None = None,
    bronze: Path = BRONZE,
    silver: Path = SILVER,
    quarantine: Path = QUARANTINE,
) -> dict[str, int]:
    """Validate bronze rows (one day, or all if day is None) and MERGE them into silver."""
    filters = [("batch_date", "=", day)] if day else None
    source = DeltaTable(bronze).to_pyarrow_table(filters=filters, engine="datafusion")
    df = source.select([*SPEC.columns, "batch_date"]).to_pandas()
    text = df[list(SPEC.columns)].astype(object)

    good_idx, bad = split_good_bad(SPEC, text)
    _save_quarantine(df, bad, day, quarantine)
    rate = reject_rate(len(bad), len(df))
    if rate > MAX_REJECT_RATE:
        raise LoadError(
            f"circuit breaker: {rate:.1%} of rows rejected (limit {MAX_REJECT_RATE:.0%}). "
            f"Silver not changed. See {quarantine}"
        )

    typed = type_schema(SPEC).validate(text.loc[good_idx].replace("", pd.NA))
    if typed.duplicated(list(SPEC.key)).any():
        raise LoadError(f"duplicate {SPEC.key} in bronze: the grain is wrong. Silver not changed.")
    typed["batch_date"] = df.loc[good_idx, "batch_date"]
    rows = pa.Table.from_pandas(typed, schema=SILVER_SCHEMA, preserve_index=False)

    table = DeltaTable.create(silver, schema=SILVER_SCHEMA, mode="ignore")
    columns = SILVER_SCHEMA.names
    changed = " OR ".join(f"(t.{c} IS DISTINCT FROM s.{c})" for c in columns)
    # No delete clause, on purpose: an order missing from a re-sent file stays
    # in silver, the same as the Postgres upsert. A short file loses nothing.
    stats = (
        table.merge(
            rows,
            predicate=" AND ".join(f"t.{k} = s.{k}" for k in SPEC.key),
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update(updates={c: f"s.{c}" for c in columns}, predicate=changed)
        .when_not_matched_insert(updates={c: f"s.{c}" for c in columns})
        .execute()
    )
    inserted, updated = stats["num_target_rows_inserted"], stats["num_target_rows_updated"]
    return {
        "read": len(df),
        "rejected": len(bad),
        "inserted": inserted,
        "updated": updated,
        "unchanged": len(rows) - inserted - updated,
    }


def _save_quarantine(
    df: pd.DataFrame, bad: dict[int, str], day: date | None, quarantine: Path
) -> None:
    """Replace the quarantined rows of the day(s) just read, so fixed rows disappear."""
    if not bad and not DeltaTable.is_deltatable(str(quarantine)):
        return
    rows = df.loc[list(bad)].assign(reason=list(bad.values()))
    write_deltalake(
        quarantine,
        pa.Table.from_pandas(rows, schema=QUARANTINE_SCHEMA, preserve_index=False),
        mode="overwrite",
        predicate=f"batch_date = '{day.isoformat()}'" if day else None,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date", type=date.fromisoformat)
    group.add_argument("--all", action="store_true")
    args = parser.parse_args(argv)

    if args.date:
        rows = load_bronze_day(args.date)
        if rows is None:
            print(f"{args.date}  skipped (no file)")
            return 0
        print(f"bronze: {args.date}, {rows:,} rows")
        _print_silver(merge_silver(args.date))
        return 0

    days = sorted(date.fromisoformat(p.stem) for p in LANDING.glob("*.csv"))
    if not days:
        print(f"No files in {LANDING}. Run `python -m ingest.split_batches` first.")
        return 1
    total = sum(load_bronze_day(day) or 0 for day in days)
    print(f"bronze: {len(days)} days, {total:,} rows")
    _print_silver(merge_silver())  # one MERGE for all days, not 634
    return 0


def _print_silver(stats: dict[str, int]) -> None:
    print("silver: " + " ".join(f"{k}={v:,}" for k, v in stats.items()))


if __name__ == "__main__":
    sys.exit(main())
