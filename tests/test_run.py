"""Unit tests for ingest/run.py (no database needed)."""

from datetime import date

from ingest import run
from ingest.load_raw import LoadResult

# ---------- days_to_load: pure logic ----------

def test_starts_at_the_watermark_day_to_catch_late_rows():
    days = run.days_to_load(date(2017, 11, 24), date(2017, 11, 26))
    assert days == [date(2017, 11, 24), date(2017, 11, 25), date(2017, 11, 26)]


def test_empty_table_starts_at_first_day():
    days = run.days_to_load(None, date(2016, 9, 5))
    assert days[0] == run.FIRST_DAY                                           # (1)


# ---------- main: replace the DB parts with fakes ----------

def fake_result(status: str) -> LoadResult:
    return LoadResult(table="orders", run_id=1, status=status)


def test_failed_load_makes_main_return_1(monkeypatch):
    monkeypatch.setattr(run, "get_engine", lambda: None)
    monkeypatch.setattr(run, "load_day", lambda engine, day: fake_result("failed"))  # (2)
    assert run.main(["--date", "2017-11-24"]) == 1


def test_missing_file_is_skipped_not_failed(monkeypatch):
    monkeypatch.setattr(run, "get_engine", lambda: None)
    monkeypatch.setattr(run, "load_day", lambda engine, day: None)   # (3)
    assert run.main(["--date", "2016-09-08"]) == 0