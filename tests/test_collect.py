"""수집 결과 판정 테스트. DB 대신 SQL 호출을 기록하는 가짜 연결을 쓴다."""
import datetime as dt

import pytest

from ingestion.collect import EmptyOnTradingDay, IncompleteFetch, batch_id_for, is_non_retryable_error, run_collection
from ingestion.sources.dart import DartError
from ingestion.sources.base import FetchResult

DAY = dt.date(2099, 1, 1)


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append(("execute", sql.split()[0], params))

    def executemany(self, sql, rows):
        self.log.append(("executemany", sql.split()[0], len(rows)))


class FakeConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return FakeCursor(self.log)

    def commit(self):
        self.log.append(("commit",))

    def rollback(self):
        self.log.append(("rollback",))

    def final_status(self):
        updates = [p for kind, verb, p in (e for e in self.log if e[0] == "execute") if verb == "update"]
        return updates[-1]


def result(n, total=None):
    return FetchResult(total_count=n if total is None else total, records=[({"k": i}, {}) for i in range(n)], pages=1)


def test_loads_rows():
    conn = FakeConn()
    out = run_collection(conn, "dart_disclosure", "b1", DAY, True, lambda d: result(3))
    assert out.loaded == 3 and not out.calendar_mismatch
    assert ("executemany", "insert", 3) in conn.log
    assert conn.final_status() == (3, 3, "b1")  # api_total_count, loaded_count, batch_id


def test_closed_day_zero_rows_is_success():
    conn = FakeConn()
    out = run_collection(conn, "dart_disclosure", "b1", DAY, False, lambda d: result(0))
    assert out.loaded == 0
    assert conn.final_status() == (0, 0, "b1")


def test_trading_day_zero_rows_fails_and_records():
    conn = FakeConn()
    with pytest.raises(EmptyOnTradingDay):
        run_collection(conn, "daily_price", "b1", DAY, True, lambda d: result(0))
    total, error, batch = conn.final_status()
    assert total == 0 and error.startswith("EmptyOnTradingDay") and batch == "b1"


def test_partial_fetch_fails():
    conn = FakeConn()
    with pytest.raises(IncompleteFetch):
        run_collection(conn, "daily_price", "b1", DAY, True, lambda d: result(2, total=3))
    assert not any(e[0] == "executemany" for e in conn.log)


def test_calendar_mismatch_flag():
    out = run_collection(FakeConn(), "daily_price", "b1", DAY, False, lambda d: result(1))
    assert out.calendar_mismatch


def test_batch_id_format():
    assert batch_id_for("dart_disclosure", DAY, "manual__x", 2) == "dart_disclosure__2099-01-01__manual__x__try2"


def test_non_retryable_source_error_is_detected():
    assert is_non_retryable_error(DartError("API 오류 020", retryable=False))
    assert not is_non_retryable_error(EmptyOnTradingDay("공개 지연"))
