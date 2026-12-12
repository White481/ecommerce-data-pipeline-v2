"""Smoke check: can Python reach Postgres, and did sql/init.sql create the layers?

Run with:  make check-db
"""

import sys

from sqlalchemy import text

from ingest.db import get_engine

EXPECTED_SCHEMAS = {"raw", "audit", "staging", "marts"}


def main() -> int:
    engine = get_engine()
    with engine.connect() as conn:
        version = conn.execute(text("SELECT version()")).scalar_one()
        found = set(
            conn.execute(
                text("SELECT schema_name FROM information_schema.schemata")
            ).scalars()
        )

    print(f"Connected: {version.split(',')[0]}")
    missing = EXPECTED_SCHEMAS - found
    if missing:
        print(f"Missing schemas: {sorted(missing)}. Did sql/init.sql run?")
        return 1
    print(f"Schemas OK: {sorted(EXPECTED_SCHEMAS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
