"""빈 날 점검: 받았어야 할 날짜인데 성공한 수집 배치가 없는 날을 찾는다. Airflow 비의존.

왜 필요한가
- 수집 태스크가 최종 실패하면 2-1 알림이 가지만, 그 뒤 아무도 다시 받지 않으면 빈 날로 남는다.
  (실제 사례: 2025-01-07. 백필 중 첫 태스크가 교착 상태로 실패했는데 DAG 실행은 성공으로 표시됨)
- Mac/Docker가 꺼져 놓친 스케줄은 catchup이 메우지만, 그래도 남는 빈 날을 데이터 기준으로 한 번 더 확인한다.

"받았어야 할 날짜" (실행일 R 기준)
- 실행일 T의 실행은 [T의 직전 거래일, T) 를 받는다 (krx_calendar.plan_targets).
- 그래서 T = R의 직전 거래일보다 앞선 날짜 d(< T)는 R 이전 실행들이 이미 받았어야 한다.
  [T, R)는 지금 실행(또는 다음 거래일 실행)이 받을 몫이라 점검에서 뺀다 → 실패는 2-1 알림이 따로 알린다.
- 시세: 그중 달력상 거래일 / 공시: 모든 날 (주말·휴장일에도 DART 접수가 있을 수 있음)
- 달력이 틀린 날(실제 휴장인데 거래일로 봄)은 매일 빈 날로 잡힌다 → krx_calendar_overrides.yaml에 추가하면 사라진다.
"""
from __future__ import annotations

import datetime as dt
from typing import Callable, Iterable, Mapping

from ingestion.krx_calendar import is_trading_day, previous_trading_day

SOURCES = ("daily_price", "dart_disclosure")


class CollectionGapError(RuntimeError):
    """받았어야 할 날짜에 성공한 수집 배치가 없다."""


def due_cutoff(run_date: dt.date) -> dt.date:
    """이 날짜보다 앞선 날은 이전 실행들이 이미 받았어야 한다."""
    return previous_trading_day(run_date)


def expected_dates(
    source: str, start: dt.date, cutoff: dt.date, is_trading: Callable[[dt.date], bool] = is_trading_day
) -> list[dt.date]:
    days = [start + dt.timedelta(days=i) for i in range((cutoff - start).days)]
    if source == "daily_price":
        return [d for d in days if is_trading(d)]
    if source == "dart_disclosure":
        return days
    raise ValueError(f"알 수 없는 소스: {source}")


def find_gaps(
    succeeded: Mapping[str, Iterable[dt.date]],
    start: dt.date,
    run_date: dt.date,
    is_trading: Callable[[dt.date], bool] = is_trading_day,
) -> dict[str, list[dt.date]]:
    """소스별 빈 날 (없으면 빈 dict). succeeded: 소스 → 성공한 배치가 있는 대상 날짜들."""
    cutoff = due_cutoff(run_date)
    gaps = {}
    for source in SOURCES:
        done = set(succeeded.get(source, ()))
        missing = [d for d in expected_dates(source, start, cutoff, is_trading) if d not in done]
        if missing:
            gaps[source] = missing
    return gaps


def airflow_recovery(first: dt.date) -> str:
    return (
        "복구: 날짜마다 수동 실행 "
        f"airflow dags trigger daily_batch -c '{{\"target_date\":\"{first.isoformat()}\"}}' "
        "(많으면 해당 실행일 범위를 airflow backfill create --reprocess-behavior failed)"
    )


def describe_gaps(
    gaps: Mapping[str, list[dt.date]], start: dt.date, run_date: dt.date, max_listed: int = 10,
    recovery: Callable[[dt.date], str] = airflow_recovery,
) -> str:
    cutoff = due_cutoff(run_date)
    lines = [f"빈 날 발견 (점검 범위 {start} ~ {cutoff - dt.timedelta(days=1)}, 실행일 {run_date})"]
    for source, days in gaps.items():
        listed = ", ".join(d.isoformat() for d in days[:max_listed])
        more = f" 외 {len(days) - max_listed}일" if len(days) > max_listed else ""
        lines.append(f"- {source} {len(days)}일: {listed}{more}")
    first = min(d for days in gaps.values() for d in days)
    lines.append(recovery(first))
    return "\n".join(lines)


def load_succeeded(conn, start: dt.date) -> dict[str, set[dt.date]]:
    """raw.ingestion_batch에서 소스별로 성공한 배치가 있는 대상 날짜 (0건 성공 = 휴장 확인도 포함)."""
    with conn.cursor() as cur:
        cur.execute(
            "select distinct source, target_date from raw.ingestion_batch "
            "where status = 'success' and target_date >= %s",
            (start,),
        )
        rows = cur.fetchall()
    out: dict[str, set[dt.date]] = {}
    for source, day in rows:
        out.setdefault(source, set()).add(day)
    return out


def check_gaps(
    conn, start: dt.date, run_date: dt.date, max_listed: int = 10,
    load: Callable[..., dict[str, set[dt.date]]] | None = None,
    recovery: Callable[[dt.date], str] = airflow_recovery,
) -> int:
    """빈 날이 있으면 CollectionGapError. 없으면 점검한 날짜 수(시세 기준)를 돌려준다.

    load: 성공한 배치를 읽는 함수. 기본은 Postgres, 클라우드는 ingestion.bq_store.load_succeeded.
    """
    gaps = find_gaps((load or load_succeeded)(conn, start), start, run_date)
    if gaps:
        raise CollectionGapError(describe_gaps(gaps, start, run_date, max_listed, recovery))
    return len(expected_dates("daily_price", start, due_cutoff(run_date)))
