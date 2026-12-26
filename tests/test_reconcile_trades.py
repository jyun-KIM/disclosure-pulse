import datetime as dt

import pytest

pytest.importorskip("confluent_kafka")
pytest.importorskip("psycopg")

from tools.reconcile_trades import day_queries, explain, fetch_trades, reconcile

UTC = dt.timezone.utc
TODAY = dt.date(2026, 12, 23)


def at(day, hour, minute=0, second=0):
    return dt.datetime(2026, 12, day, hour, minute, second, tzinfo=UTC)


def test_range_is_split_by_utc_day():
    assert list(day_queries(at(21, 22), at(23, 1), TODAY)) == [{"days_ago": 2}, {"days_ago": 1}, {"to": "01:00:01"}]


def test_end_at_last_second_of_day_reads_whole_day():
    assert list(day_queries(at(22, 5), at(22, 23, 59, 59), TODAY)) == [{"days_ago": 1}]


def test_pages_until_before_start_and_filters_range():
    ids = {at(23, 5, m): m for m in range(10)}  # 05:00 ~ 05:09, 번호 = 분
    newest_first = sorted(ids, reverse=True)
    calls = []

    def fetch(params):
        calls.append(params)
        older = [t for t in newest_first if ids[t] < params.get("cursor", 99)]
        return [{"sequential_id": ids[t], "timestamp": int(t.timestamp() * 1000)} for t in older[:3]]

    got = fetch_trades("X", at(23, 5, 2), at(23, 5, 8), TODAY, fetch)
    assert sorted(got) == [2, 3, 4, 5, 6, 7]
    assert "to" in calls[0] and "to" not in calls[1] and calls[1]["cursor"] == 7


def test_missing_trade_is_explained_only_inside_recorded_window():
    windows = [("gap", at(23, 5, 0), at(23, 5, 1))]
    assert explain(at(23, 5, 0, 30), windows) == "gap"
    assert explain(at(23, 5, 1, 1), windows) == "gap"  # 전달 시간 1초 허용
    assert explain(at(23, 5, 1, 2), windows) is None


class FakeConn:
    """구간 조회와 '우리에게 있는 번호' 조회에만 답한다."""

    def __init__(self, windows, ours):
        self.windows, self.ours = windows, ours

    def execute(self, query, params=None):
        self.rows = self.windows if "missing_window" in query else [(sid,) for sid in params[1] if sid in self.ours]
        return self

    def fetchall(self):
        return self.rows

    def __iter__(self):
        return iter(self.rows)


def test_reconcile_counts_causes_and_keeps_lost_trades_for_fill():
    trades = [{"sequential_id": m, "timestamp": int(at(23, 5, m).timestamp() * 1000)} for m in range(9, 1, -1)]
    conn = FakeConn([("gap", at(23, 5, 3), at(23, 5, 4))], ours={2, 5, 6, 7, 8})
    (result,), unexplained = reconcile(
        conn, ["X"], at(23, 5, 0), at(23, 6), TODAY, lambda p: [] if "cursor" in p else trades
    )
    assert (result["rest"], result["missing"], result["causes"]) == (8, 3, {"gap": 2, "unexplained": 1})
    assert sorted(result["lost"]) == [3, 4, 9]
    assert [(code, sid) for code, sid, _ in unexplained] == [("X", 9)]
