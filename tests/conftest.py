"""Shared test fixtures.

Integration tests (marked `integration`) need the Docker Postgres from `make up`.
They never touch your real database: they create a separate one called
<POSTGRES_DB>_test, and skip cleanly if Postgres is not running.
"""

import csv
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

from ingest import db
from ingest.setup_db import apply_schema
from ingest.tables import TABLES


@pytest.fixture(scope="session")
def test_engine():
    try:
        base_url = db.build_url()
    except RuntimeError as exc:
        pytest.skip(f"no database settings: {exc}")

    test_db = f"{base_url.database}_test"
    admin = create_engine(base_url.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            conn.execute(text(f'DROP DATABASE IF EXISTS "{test_db}" WITH (FORCE)'))
            conn.execute(text(f'CREATE DATABASE "{test_db}"'))
    except OperationalError:
        pytest.skip("Postgres is not reachable. Start it with `make up`.")

    engine = create_engine(base_url.set(database=test_db))
    apply_schema(engine)
    yield engine
    engine.dispose()
    with admin.connect() as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{test_db}" WITH (FORCE)'))
    admin.dispose()


@pytest.fixture
def clean_db(test_engine):
    """Empty every raw table and the audit log before each test."""
    names = ", ".join(f"raw.{t.name}" for t in TABLES)
    with test_engine.begin() as conn:
        conn.execute(text(f"TRUNCATE {names}, audit.rejected_rows, audit.pipeline_runs RESTART IDENTITY"))
    return test_engine


def write_csv(path: Path, header, rows) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    return path
