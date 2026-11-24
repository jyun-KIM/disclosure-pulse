"""KRX 거래일 판단과 수집 대상 날짜 계산.

달력은 "예상"일 뿐이고 최종 판단은 API 응답(데이터 유무)이 한다.
그래서 달력이 휴장으로 본 평일도 수집 대상에 넣어 한 번 확인한다 (expected_trading=False).
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from functools import lru_cache

from ingestion.config import load_yaml


@dataclass(frozen=True)
class Target:
    date: dt.date
    expected_trading: bool  # 달력상 거래일인가


def _to_date(value) -> dt.date:
    return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value))


@lru_cache(maxsize=1)
def _overrides() -> tuple[frozenset[dt.date], frozenset[dt.date]]:
    raw = load_yaml("krx_calendar_overrides.yaml")
    closed = frozenset(_to_date(d) for d in raw.get("closed") or [])
    opened = frozenset(_to_date(d) for d in raw.get("open") or [])
    return closed, opened


@lru_cache(maxsize=1)
def _xkrx():
    import exchange_calendars as xcals  # 무거운 import는 필요할 때만

    return xcals.get_calendar("XKRX")


def is_trading_day(day: dt.date) -> bool:
    closed, opened = _overrides()
    if day in closed:
        return False
    if day in opened:
        return True
    if day.weekday() >= 5:
        return False
    cal = _xkrx()
    if not (cal.first_session.date() <= day <= cal.last_session.date()):
        raise ValueError(
            f"{day}는 exchange_calendars XKRX 지원 범위({cal.first_session.date()}~{cal.last_session.date()}) 밖입니다. "
            "라이브러리를 업그레이드하세요."
        )
    return bool(cal.is_session(day.isoformat()))


def previous_trading_day(day: dt.date) -> dt.date:
    d = day - dt.timedelta(days=1)
    while not is_trading_day(d):
        d -= dt.timedelta(days=1)
    return d


def plan_targets(run_date: dt.date, override: dt.date | None = None, include_weekends: bool = False) -> list[Target]:
    """실행 날짜(KST)에 수집할 대상 날짜 목록.

    - override(수동 실행 파라미터)가 있으면 그 날짜 하나.
    - 실행일이 휴장이면 빈 목록 (시세는 영업일에만 공개되므로 수집할 게 없다).
    - 아니면 직전 거래일 + 그 사이에 달력이 휴장으로 본 평일(탐색용).
      예) 월요일 실행 → 금요일. 화요일 실행인데 월요일이 공휴일 → 금요일 + 월요일(탐색).
    include_weekends=False(시세): 주말은 탐색하지 않는다 (KRX는 주말에 거래하지 않는다는 가정).
    include_weekends=True(공시): 사이의 모든 날을 넣는다. 거래소가 쉬어도 DART는 접수하는 날이 있을 수 있다.
    """
    if override is not None:
        return [Target(override, is_trading_day(override))]
    if not is_trading_day(run_date):
        return []
    prev = previous_trading_day(run_date)
    targets = [Target(prev, True)]
    d = prev + dt.timedelta(days=1)
    while d < run_date:
        if include_weekends or d.weekday() < 5:
            targets.append(Target(d, False))
        d += dt.timedelta(days=1)
    return targets
