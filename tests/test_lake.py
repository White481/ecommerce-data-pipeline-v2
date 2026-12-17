"""Tests for the bronze and silver Delta tables (local files only, no database needed)."""

from datetime import date, datetime

import pytest
from deltalake import DeltaTable

from ingest.lake import SPEC, load_bronze_day, merge_silver
from ingest.load_raw import LoadError
from ingest.reconcile_lake import differences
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


def test_new_column_is_kept_in_bronze_and_older_days_read_as_null(dirs):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", SPEC.columns, [O1])
    load_bronze_day(DAY, landing, bronze)
    write_csv(landing / f"{OTHER_DAY}.csv", [*SPEC.columns, "coupon_code"], [[*O2, "SAVE10"]])
    load_bronze_day(OTHER_DAY, landing, bronze)
    assert [r["coupon_code"] for r in rows(bronze)] == [None, "SAVE10"]

    load_bronze_day(DAY, landing, bronze)  # an old-format file still loads afterwards
    assert [r["coupon_code"] for r in rows(bronze)] == [None, "SAVE10"]


@pytest.mark.parametrize("extra", ["batch_date", "order_id", ""])
def test_unusable_extra_column_is_an_error(dirs, extra):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", [*SPEC.columns, extra], [[*O1, "x"]])
    with pytest.raises(LoadError):
        load_bronze_day(DAY, landing, bronze)
    assert not bronze.exists()


def test_wrong_header_writes_nothing(dirs):
    landing, bronze = dirs
    write_csv(landing / f"{DAY}.csv", ["wrong", *SPEC.columns[1:]], [O1])
    with pytest.raises(LoadError):
        load_bronze_day(DAY, landing, bronze)
    assert not bronze.exists()


# ---------- silver ----------

@pytest.fixture
def run_day(tmp_path):
    """Write one landing file, then run bronze and silver for that day."""
    landing = tmp_path / "landing"
    landing.mkdir()
    bronze, silver, quarantine = (tmp_path / n for n in ("bronze", "silver", "quarantine"))

    def run(day, orders, header=SPEC.columns):
        write_csv(landing / f"{day}.csv", header, orders)
        load_bronze_day(day, landing, bronze)
        return merge_silver(day, bronze, silver, quarantine)

    run.silver, run.quarantine = silver, quarantine
    return run


def changed(order, column, value):
    return [value if c == column else v for c, v in zip(SPEC.columns, order, strict=True)]


def good_orders(n):
    return [changed(O1, "order_id", f"good{i}") for i in range(n)]


def test_silver_is_typed_and_empty_becomes_null(run_day):
    run_day(DAY, [O3])
    [row] = rows(run_day.silver)
    assert row["order_purchase_timestamp"] == datetime.fromisoformat("2018-08-08 08:38:49")
    assert row["order_delivered_customer_date"] is None


def test_new_source_column_does_not_reach_silver(run_day):
    stats = run_day(DAY, [[*O1, "SAVE10"]], header=[*SPEC.columns, "coupon_code"])
    assert stats["inserted"] == 1
    assert "coupon_code" not in rows(run_day.silver)[0]


def test_merging_a_day_twice_changes_nothing(run_day):
    assert run_day(DAY, [O1, O2])["inserted"] == 2
    again = run_day(DAY, [O1, O2])
    assert (again["inserted"], again["updated"], again["unchanged"]) == (0, 0, 2)


def test_only_the_changed_order_is_updated(run_day):
    run_day(DAY, [O1, O3])
    # shipped -> delivered, and an empty date gets a value (NULL-safe comparison)
    o3 = changed(O3, "order_status", "delivered")
    o3 = changed(o3, "order_delivered_customer_date", "2018-08-20 10:00:00")
    stats = run_day(DAY, [O1, o3])
    assert (stats["inserted"], stats["updated"], stats["unchanged"]) == (0, 1, 1)
    assert rows(run_day.silver)[1]["order_status"] == "delivered"


def test_order_missing_from_a_resent_file_stays_in_silver(run_day):
    run_day(DAY, [O1, O2])
    run_day(DAY, [O1])
    assert ids(run_day.silver) == ["o1", "o2"]


def test_bad_row_is_quarantined_until_the_source_fixes_it(run_day):
    bad = changed(O2, "order_status", "nonsense")
    stats = run_day(DAY, [*good_orders(30), bad])
    assert (stats["inserted"], stats["rejected"]) == (30, 1)
    [row] = rows(run_day.quarantine)
    assert row["order_id"] == "o2" and "order_status" in row["reason"]

    assert run_day(DAY, [*good_orders(30), O2])["inserted"] == 1
    assert rows(run_day.quarantine) == []


def test_circuit_breaker_leaves_silver_unchanged(run_day):
    run_day(DAY, [O1])
    with pytest.raises(LoadError, match="circuit breaker"):
        run_day(DAY, [changed(O1, "order_status", "nonsense"), O2])
    assert ids(run_day.silver) == ["o1"]
    assert len(rows(run_day.quarantine)) == 1


def test_duplicate_order_in_one_file_is_an_error(run_day):
    with pytest.raises(LoadError, match="duplicate"):
        run_day(DAY, [O1, O1])


def test_reconcile_finds_a_changed_value(run_day):
    run_day(DAY, [O1, O3])
    silver = DeltaTable(run_day.silver).to_pyarrow_table(engine="datafusion")
    same = differences(silver, silver)
    assert (same["only_in_silver"], same["only_in_postgres"]) == (0, 0)
    run_day(DAY, [O1, changed(O3, "order_status", "canceled")])
    newer = DeltaTable(run_day.silver).to_pyarrow_table(engine="datafusion")
    diff = differences(newer, silver)
    assert (diff["only_in_silver"], diff["only_in_postgres"]) == (1, 1)
