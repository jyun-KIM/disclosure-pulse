"""수집 1회(소스 × 대상 날짜)의 공통 흐름. Airflow 비의존.

start_batch(running) → fetch → 결과 판정 → complete_batch(행 + success, 한 트랜잭션)
                                         └ 실패 시 fail_batch(failed + 오류 메시지) 후 예외를 다시 던짐 → Airflow 재시도

결과 판정 (달력은 예상, 최종 판단은 데이터 유무):
| 달력 예상 | 받은 결과          | 처리                    |
| 무관      | 데이터 있음        | 적재                    |
| 휴장      | 0건                | 성공·0건 = 휴장 확인     |
| 거래일    | 0건                | 실패 → 재시도           |
| 무관      | 받은 수 ≠ 전체 건수 | 실패 → 재시도           |
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any, Callable

from ingestion import loader
from ingestion.sources.base import FetchResult


class EmptyOnTradingDay(RuntimeError):
    """거래일로 예상했는데 0건. 공개 지연이거나 달력이 틀렸다 → 재시도."""


class IncompleteFetch(RuntimeError):
    """API가 알려준 전체 건수만큼 받지 못했다."""


def is_non_retryable_error(exc: BaseException) -> bool:
    """Airflow 재시도를 해도 해결되지 않는 소스 오류인지 판정한다."""
    return getattr(exc, "retryable", True) is False


@dataclass(frozen=True)
class Outcome:
    batch_id: str
    loaded: int
    expected_trading: bool

    @property
    def calendar_mismatch(self) -> bool:
        """달력은 휴장인데 데이터가 있었다 → 예외 목록(open) 추가 검토."""
        return self.loaded > 0 and not self.expected_trading


def batch_id_for(source: str, target_date: dt.date, run_id: str, try_number: int) -> str:
    return f"{source}__{target_date}__{run_id}__try{try_number}"


def run_collection(
    conn,
    source: str,
    batch_id: str,
    target_date: dt.date,
    expected_trading: bool,
    fetch: Callable[[dt.date], FetchResult],
    store: Any = loader,
) -> Outcome:
    """store: 배치를 기록하는 곳. 기본은 Postgres(ingestion.loader), 클라우드는 ingestion.bq_store.BigQueryStore."""
    store.start_batch(conn, batch_id, source, target_date)
    total = None
    try:
        result = fetch(target_date)
        total = result.total_count
        n = len(result.records)
        if n == 0 and expected_trading:
            raise EmptyOnTradingDay(f"{source} {target_date}: 거래일 예상인데 0건 (공개 지연 또는 달력 오류)")
        if n != total:
            raise IncompleteFetch(f"{source} {target_date}: 전체 {total}건 중 {n}건만 수신 ({result.pages}페이지)")
        loaded = store.complete_batch(conn, batch_id, source, target_date, result.records, total)
    except Exception as e:
        store.fail_batch(conn, batch_id, f"{type(e).__name__}: {e}", total)
        raise
    return Outcome(batch_id, loaded, expected_trading)
