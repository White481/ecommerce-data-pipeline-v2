"""Load the Olist CSVs into the raw schema, idempotently, with an audit row per table.

Run with:
    make load                                  # all 9 tables
    python -m ingest.load_raw --table orders   # one table

How one table is loaded:
    1. Read the CSV as text and check the header          -> stop early on schema drift
    2. Validate every row (ingest/validate.py, Phase 2)   -> bad rows go to audit.rejected_rows
    3. Circuit breaker: too many bad rows?                -> stop, the source probably changed
Then, inside ONE transaction (all-or-nothing):
    4. COPY the good rows into a temporary "stage" table   -> fast bulk load
    5. Check the stage has no duplicate keys (the grain)   -> stop if the grain is wrong
    6. Merge the stage into raw.<table>:
         upsert       INSERT ... ON CONFLICT (key) DO UPDATE, only when something changed
         full_refresh TRUNCATE + INSERT (for geolocation, which has no key)
Before and after, a row in audit.pipeline_runs records what happened, in its own
transaction, so even a failed (rolled back) load leaves a record.

Running it twice gives the same tables: the second run reports 0 inserted, 0 updated.
"""

import argparse
import csv
import io
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from ingest.db import get_engine
from ingest.tables import TABLES, TABLES_BY_NAME, TableSpec
from ingest.validate import split_good_bad

DATA_DIR = Path("data/olist")

# Circuit breaker: if more than this share of a file is bad, load nothing.
# A few bad rows are normal; 20% bad usually means the source format changed.
MAX_REJECT_RATE = float(os.getenv("MAX_REJECT_RATE", "0.05"))


class LoadError(Exception):
    """A problem with the input file. The table is left exactly as it was."""


@dataclass
class LoadResult:
    table: str
    run_id: int
    status: str
    rows_read: int = 0
    rows_rejected: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    error: str | None = None


# ---------------------------------------------------------------------------
# Pure helpers (no database): easy to unit test
# ---------------------------------------------------------------------------

def read_header(path: Path) -> list[str]:
    # utf-8-sig drops the invisible BOM some Kaggle files start with
    with path.open(encoding="utf-8-sig", newline="") as f:
        return next(csv.reader(f), [])


def check_header(spec: TableSpec, header: list[str]) -> None:
    """Fail if the file's columns are not exactly the ones we expect (schema drift)."""
    if tuple(header) != spec.columns:
        missing = [c for c in spec.columns if c not in header]
        extra = [c for c in header if c not in spec.columns]
        raise LoadError(
            f"{spec.file}: header does not match raw.{spec.name}. "
            f"missing={missing} extra={extra} (or the order changed)"
        )


def read_csv_as_text(path: Path) -> pd.DataFrame:
    """Every value as a string, exactly as in the file ("" for empty, "NA" stays "NA")."""
    return pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")


def reject_rate(rejected: int, read: int) -> float:
    return rejected / read if read else 0.0


def build_duplicate_check_sql(spec: TableSpec, stage: str) -> str:
    keys = ", ".join(spec.key)
    return f"SELECT {keys}, COUNT(*) AS n FROM {stage} GROUP BY {keys} HAVING COUNT(*) > 1 LIMIT 5"


def build_upsert_sql(spec: TableSpec, stage: str) -> str:
    """INSERT new keys; UPDATE existing keys only if a value really changed.

    RETURNING (xmax = 0) is a Postgres trick: xmax is 0 for a freshly inserted
    row and non-zero for an updated one, so we can count inserts vs updates.
    Rows that did not change are not touched, so they are not returned at all.
    """
    cols = ", ".join(spec.columns)
    keys = ", ".join(spec.key)
    non_key = [c for c in spec.columns if c not in spec.key]
    set_clause = ",\n        ".join(f"{c} = EXCLUDED.{c}" for c in non_key)
    old = ", ".join(f"t.{c}" for c in non_key)
    new = ", ".join(f"EXCLUDED.{c}" for c in non_key)
    return f"""
    INSERT INTO raw.{spec.name} AS t ({cols}, _run_id)
    SELECT {cols}, :run_id FROM {stage}
    ON CONFLICT ({keys}) DO UPDATE SET
        {set_clause},
        _run_id = EXCLUDED._run_id,
        _loaded_at = now()
    WHERE ROW({old}) IS DISTINCT FROM ROW({new})
    RETURNING (xmax = 0) AS inserted
    """


# ---------------------------------------------------------------------------
# Audit log: separate short transactions, so they survive a rollback
# ---------------------------------------------------------------------------

def start_run(engine: Engine, spec: TableSpec) -> int:
    with engine.begin() as conn:
        return conn.execute(
            text(
                "INSERT INTO audit.pipeline_runs (table_name, source_file, load_strategy, status) "
                "VALUES (:t, :f, :s, 'running') RETURNING run_id"
            ),
            {"t": spec.name, "f": spec.file, "s": spec.strategy},
        ).scalar_one()


def finish_run(engine: Engine, result: LoadResult) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE audit.pipeline_runs SET
                    status = :status, rows_read = :read, rows_rejected = :rej,
                    rows_inserted = :ins,
                    rows_updated = :upd, rows_unchanged = :unch,
                    error_message = :err, finished_at = now()
                WHERE run_id = :run_id
                """
            ),
            {
                "status": result.status,
                "read": result.rows_read,
                "rej": result.rows_rejected,
                "ins": result.rows_inserted,
                "upd": result.rows_updated,
                "unch": result.rows_unchanged,
                "err": result.error,
                "run_id": result.run_id,
            },
        )


def save_rejected(
    engine: Engine, spec: TableSpec, run_id: int, df: pd.DataFrame, bad: dict[int, str]
) -> None:
    """Quarantine: keep each bad row with its reason. Own transaction, so they are
    kept even when the circuit breaker then stops the load."""
    if not bad:
        return
    records = [
        {
            "run_id": run_id,
            "table_name": spec.name,
            "row_number": int(i) + 1,
            "reason": reason,
            "payload": json.dumps(df.loc[i].to_dict(), ensure_ascii=False),
        }
        for i, reason in bad.items()
    ]
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO audit.rejected_rows (run_id, table_name, row_number, reason, payload) "
                "VALUES (:run_id, :table_name, :row_number, :reason, CAST(:payload AS JSONB))"
            ),
            records,
        )


# ---------------------------------------------------------------------------
# The load itself
# ---------------------------------------------------------------------------

def _copy_into_stage(conn: Connection, spec: TableSpec, stage: str, good: pd.DataFrame) -> None:
    cols = ", ".join(spec.columns)
    # Same column types as the raw table, but no constraints and no data.
    # ON COMMIT DROP: Postgres deletes it when the transaction ends.
    conn.exec_driver_sql(
        f"CREATE TEMP TABLE {stage} ON COMMIT DROP AS "
        f"SELECT {cols} FROM raw.{spec.name} WITH NO DATA"
    )
    # COPY is Postgres' bulk loader: far faster than INSERT row by row or
    # pandas.to_sql. We write the good rows back to CSV text in memory and
    # stream that in. Quoted commas/newlines in review text survive, and
    # empty fields become NULL.
    buffer = io.StringIO()
    good.to_csv(buffer, index=False)
    buffer.seek(0)
    cursor = conn.connection.cursor()
    cursor.copy_expert(f"COPY {stage} ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)", buffer)


def _merge(conn: Connection, spec: TableSpec, stage: str, run_id: int, result: LoadResult):
    staged = conn.execute(text(f"SELECT COUNT(*) FROM {stage}")).scalar_one()

    if spec.strategy == "full_refresh":
        conn.exec_driver_sql(f"TRUNCATE raw.{spec.name}")
        cols = ", ".join(spec.columns)
        conn.execute(
            text(
                f"INSERT INTO raw.{spec.name} ({cols}, _run_id) "
                f"SELECT {cols}, :run_id FROM {stage}"
            ),
            {"run_id": run_id},
        )
        result.rows_inserted = staged
        return

    dupes = conn.execute(text(build_duplicate_check_sql(spec, stage))).fetchall()
    if dupes:
        examples = "; ".join(str(tuple(d)) for d in dupes)
        raise LoadError(
            f"{spec.file}: key {spec.key} is not unique, so the grain is wrong. "
            f"Examples (key..., count): {examples}"
        )

    flags = conn.execute(text(build_upsert_sql(spec, stage)), {"run_id": run_id}).scalars().all()
    result.rows_inserted = sum(1 for f in flags if f)
    result.rows_updated = len(flags) - result.rows_inserted
    result.rows_unchanged = staged - len(flags)


def load_table(engine: Engine, spec: TableSpec, data_dir: Path = DATA_DIR) -> LoadResult:
    path = data_dir / spec.file
    run_id = start_run(engine, spec)
    result = LoadResult(table=spec.name, run_id=run_id, status="running")
    try:
        if not path.exists():
            raise LoadError(f"{path} not found. Run `make download` first.")
        check_header(spec, read_header(path))
        df = read_csv_as_text(path)
        result.rows_read = len(df)

        good_idx, bad = split_good_bad(spec, df)
        result.rows_rejected = len(bad)
        save_rejected(engine, spec, run_id, df, bad)
        rate = reject_rate(len(bad), len(df))
        if rate > MAX_REJECT_RATE:
            raise LoadError(
                f"circuit breaker: {rate:.1%} of rows rejected (limit {MAX_REJECT_RATE:.0%}). "
                f"Nothing loaded. See audit.rejected_rows WHERE run_id = {run_id}"
            )

        stage = f"_stage_{spec.name}"
        with engine.begin() as conn:  # one transaction: all of it, or nothing
            _copy_into_stage(conn, spec, stage, df.loc[good_idx])
            _merge(conn, spec, stage, run_id, result)
        result.status = "success"
    except Exception as exc:  # noqa: BLE001 -- record ANY failure in the audit log
        result.status = "failed"
        result.error = f"{type(exc).__name__}: {exc}".splitlines()[0][:1000]
    finish_run(engine, result)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load Olist CSVs into the raw schema")
    parser.add_argument("--table", choices=sorted(TABLES_BY_NAME), help="load only this table")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    args = parser.parse_args(argv)

    specs = [TABLES_BY_NAME[args.table]] if args.table else list(TABLES)
    engine = get_engine()

    print(
        f"{'table':<34}{'status':<9}{'read':>10}{'rejected':>10}"
        f"{'inserted':>10}{'updated':>9}{'unchanged':>11}"
    )
    failed = 0
    for spec in specs:
        r = load_table(engine, spec, args.data_dir)
        print(
            f"{r.table:<34}{r.status:<9}{r.rows_read:>10,}{r.rows_rejected:>10,}"
            f"{r.rows_inserted:>10,}"
            f"{r.rows_updated:>9,}{r.rows_unchanged:>11,}"
        )
        if r.error:
            print(f"    error (run_id={r.run_id}): {r.error}")
            failed += 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
