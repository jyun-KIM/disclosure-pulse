import datetime as dt

import pytest

from ingestion.krx_calendar import Target, is_trading_day, plan_targets

D = dt.date


@pytest.mark.parametrize(
    "day, expected",
    [
        (D(2026, 11, 20), True),   # 금
        (D(2026, 11, 21), False),  # 토
        (D(2025, 5, 1), False),    # 근로자의 날 휴장 (공휴일 달력엔 없음)
        (D(2025, 12, 31), False),  # 연말 휴장
        (D(2026, 7, 17), False),   # 제헌절: 라이브러리 미반영 → overrides로 보정
    ],
)
def test_is_trading_day(day, expected):
    assert is_trading_day(day) is expected


def test_weekday_run_collects_previous_trading_day():
    assert plan_targets(D(2026, 11, 24)) == [Target(D(2026, 11, 23), True)]


def test_monday_run_collects_friday():
    assert plan_targets(D(2026, 11, 23)) == [Target(D(2026, 11, 20), True)]


def test_closed_run_date_collects_nothing():
    assert plan_targets(D(2026, 11, 21)) == []
    assert plan_targets(D(2026, 7, 17)) == []


def test_calendar_closed_weekdays_in_between_are_probed():
    # 7/20(월) 실행: 직전 거래일은 7/16(목), 7/17(금)은 달력상 휴장 → 탐색 대상
    assert plan_targets(D(2026, 7, 20)) == [Target(D(2026, 7, 16), True), Target(D(2026, 7, 17), False)]


def test_year_end():
    # 12/31 휴장, 1/1 공휴일 → 1/2 실행은 12/30을 수집하고 두 날을 탐색
    assert plan_targets(D(2026, 1, 2)) == [
        Target(D(2025, 12, 30), True),
        Target(D(2025, 12, 31), False),
        Target(D(2026, 1, 1), False),
    ]


def test_manual_override_ignores_run_date():
    assert plan_targets(D(2026, 11, 22), override=D(2026, 11, 20)) == [Target(D(2026, 11, 20), True)]
    assert plan_targets(D(2026, 11, 24), override=D(2026, 7, 17)) == [Target(D(2026, 7, 17), False)]


def test_include_weekends_for_disclosures():
    # 공시: 월요일 실행 → 금·토·일 모두 수집 (주말은 휴장 예상 → 0건이어도 정상)
    assert plan_targets(D(2026, 11, 23), include_weekends=True) == [
        Target(D(2026, 11, 20), True),
        Target(D(2026, 11, 21), False),
        Target(D(2026, 11, 22), False),
    ]
    # 평일 사이에는 차이 없음
    assert plan_targets(D(2026, 11, 24), include_weekends=True) == [Target(D(2026, 11, 23), True)]
