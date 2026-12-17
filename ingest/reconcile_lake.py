"""Check that silver orders equal raw.orders in Postgres, value by value.

Run with:  python -m ingest.reconcile_lake   (exit code 1 if anything differs)
"""

import sys

import duckdb
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

from ingest.db import get_engine
from ingest.lake import SILVER, SILVER_SCHEMA, SPEC


def differences(silver, postgres) -> dict[str, int]:
    """Row counts, and how many rows exist on one side only (any column differs)."""
    cols = ", ".join(SPEC.columns)
    con = duckdb.connect()
    con.register("silver", silver)
    con.register("postgres", postgres)

    def count(sql: str) -> int:
        return con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]

    a, b = f"SELECT {cols} FROM silver", f"SELECT {cols} FROM postgres"
    return {
        "silver_rows": count(a),
        "postgres_rows": count(b),
        "only_in_silver": count(f"{a} EXCEPT ALL {b}"),
        "only_in_postgres": count(f"{b} EXCEPT ALL {a}"),
    }


def main() -> int:
    silver = DeltaTable(SILVER).to_pyarrow_table(engine="datafusion")
    with get_engine().connect() as conn:
        df = pd.read_sql(f"SELECT {', '.join(SPEC.columns)} FROM raw.{SPEC.name}", conn)
    schema = pa.schema([SILVER_SCHEMA.field(c) for c in SPEC.columns])
    result = differences(silver, pa.Table.from_pandas(df, schema=schema, preserve_index=False))

    print(" ".join(f"{k}={v:,}" for k, v in result.items()))
    ok = result["only_in_silver"] == result["only_in_postgres"] == 0
    print("OK: silver equals Postgres" if ok else "MISMATCH between silver and Postgres")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
