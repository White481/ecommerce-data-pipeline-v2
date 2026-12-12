"""Create the raw and audit tables (sql/raw_tables.sql).

Run with:  make setup
Safe to run again: every statement is CREATE ... IF NOT EXISTS.

Why not put this in sql/init.sql? init.sql only runs the very first time the
Docker volume is created, so tables added in later phases would never appear
on an existing database. A setup command you can re-run fixes that.
"""

import sys
from pathlib import Path

from sqlalchemy.engine import Engine

from ingest.db import get_engine

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "raw_tables.sql"


def apply_schema(engine: Engine, sql_file: Path = SQL_FILE) -> None:
    with engine.begin() as conn:
        conn.exec_driver_sql(sql_file.read_text())


def main() -> int:
    apply_schema(get_engine())
    print(f"Applied {SQL_FILE.name}: raw + audit tables are ready.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
