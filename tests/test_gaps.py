import datetime as dt

import pytest

from ingestion.gaps import CollectionGapError, check_gaps, describe_gaps, due_cutoff, expected_dates, find_gaps

D = dt.date


def _all_collected(start, run_date):
    cutoff = due_cutoff(run_date)
    return {s: set(expected_dates(s, start, cutoff)) for s in ("daily_price", "dart_disclosure")}


def test_cutoff_excludes_dates_the_current_run_collects():
    # 월요일 실행은 금(11/20)~일(11/22)을 받는다 → 점검은 목(11/19)까지
    assert due_cutoff(D(2026, 11, 23)) == D(2026, 11, 20)
    # 토요일(휴장) 실행: 금(12/4)은 다음 월요일 실행 몫 → 점검은 목(12/3)까지
    assert due_cutoff(D(2026, 12, 5)) == D(2026, 12, 4)


def test_price_expects_trading_days_dart_expects_every_day():
    start, cutoff = D(2026, 7, 15), D(2026, 7, 21)
    assert expected_dates("daily_price", start, cutoff) == [D(2026, 7, 15), D(2026, 7, 16), D(2026, 7, 20)]  # 7/17 휴장
    assert len(expected_dates("dart_disclosure", start, cutoff)) == 6  # 7/15 ~ 7/20, 주말 포함


def test_no_gap_when_everything_collected():
    start, run = D(2024, 12, 30), D(2025, 1, 13)
    assert find_gaps(_all_collected(start, run), start, run) == {}


def test_missing_day_is_reported_per_source():
    start, run = D(2024, 12, 30), D(2025, 1, 13)
    done = _all_collected(start, run)
    for s in done:
        done[s].discard(D(2025, 1, 7))  # 실제 사례: 첫 태스크 교착 상태로 시세·공시 모두 빠짐
    assert find_gaps(done, start, run) == {"daily_price": [D(2025, 1, 7)], "dart_disclosure": [D(2025, 1, 7)]}


def test_failed_date_of_current_run_is_not_a_gap_yet():
    # 1/10(금) 실행이 1/9를 받다가 실패 → 그 실행 안의 점검에선 빈 날 아님 (2-1 알림 몫)
    start, run = D(2025, 1, 6), D(2025, 1, 10)
    done = _all_collected(start, run)
    assert D(2025, 1, 9) not in done["daily_price"]
    assert find_gaps(done, start, run) == {}


def test_description_lists_dates_with_limit_and_recovery_command():
    gaps = {"daily_price": [D(2025, 1, 1) + dt.timedelta(days=i) for i in range(12)]}
    text = describe_gaps(gaps, D(2024, 11, 29), D(2025, 2, 3), max_listed=10)
    assert "daily_price 12일" in text and "외 2일" in text and "2025-01-11" not in text
    assert "\"target_date\":\"2025-01-01\"" in text


class _Cursor:
    def __init__(self, rows):
        self.rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params):
        assert "status = 'success'" in sql

    def fetchall(self):
        return self.rows


class _Conn:
    def __init__(self, rows):
        self.rows = rows

    def cursor(self):
        return _Cursor(self.rows)


def test_check_gaps_raises_with_summary():
    start, run = D(2025, 1, 6), D(2025, 1, 10)
    rows = [("daily_price", D(2025, 1, 6)), ("daily_price", D(2025, 1, 8))] + [
        ("dart_disclosure", d) for d in expected_dates("dart_disclosure", start, due_cutoff(run))
    ]
    with pytest.raises(CollectionGapError, match="daily_price 1일: 2025-01-07"):
        check_gaps(_Conn(rows), start, run)
    rows.append(("daily_price", D(2025, 1, 7)))
    assert check_gaps(_Conn(rows), start, run) == 3
