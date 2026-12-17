"""Tests for the bronze Delta table (local files only, no database needed)."""

from datetime import date

import pytest
from deltalake import DeltaTable

from ingest.lake import SPEC, load_bronze_day
from ingest.load_raw import LoadError
from tests.conftest import write_csv
from tests.sample_data import ROWS

DAY, OTHER_DAY = date(2017, 10, 2), date(2018, 7, 24)
O1, O2, O3 = ROWS["orders"]


@pytest.fixture
def dirs(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    return landing, tmp_path / "bronze"


def rows(bronze, version=None):
    table = DeltaTable(bronze, version=version).to_pyarrow_table(engine="datafusion")
    return sorted(table.to_pylist(), key=lambda r: r["order_id"])


def ids(bronze, version=None):
    return [r["order_id"] for r in rows(bronze, version)]


def test_loading_a_day_twice_does_not_duplicate(dirs):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", SPEC.columns, [O1, O2])
    assert load_bronze_day(DAY, landing, bronze) == 2
    load_bronze_day(DAY, landing, bronze)
    assert ids(bronze) == ["o1", "o2"]


def test_replacing_a_day_keeps_other_days_and_old_versions(dirs):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", SPEC.columns, [O1])
    write_csv(landing / f"{OTHER_DAY}.csv", SPEC.columns, [O2])
    load_bronze_day(DAY, landing, bronze)
    load_bronze_day(OTHER_DAY, landing, bronze)

    write_csv(landing / f"{DAY}.csv", SPEC.columns, [O3])  # the source re-sent this day
    load_bronze_day(DAY, landing, bronze)
    assert ids(bronze) == ["o2", "o3"]
    assert ids(bronze, version=1) == ["o1", "o2"]  # time travel


def test_values_are_kept_exactly_as_they_arrived(dirs):
    landing, bronze = dirs
    bad = [*O3]
    bad[2], bad[4] = "not a status", "not a date"  # bronze does not judge
    write_csv(landing / f"{DAY}.csv", SPEC.columns, [bad])
    load_bronze_day(DAY, landing, bronze)
    [row] = rows(bronze)
    assert [row[c] for c in SPEC.columns] == bad
    assert row["batch_date"] == DAY


def test_missing_file_is_skipped(dirs):
    landing, bronze = dirs
    assert load_bronze_day(DAY, landing, bronze) is None
    assert not bronze.exists()


def test_wrong_header_writes_nothing(dirs):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", ["wrong", *SPEC.columns[1:]], [O1])
    with pytest.raises(LoadError):
        load_bronze_day(DAY, landing, bronze)
    assert not bronze.exists()
