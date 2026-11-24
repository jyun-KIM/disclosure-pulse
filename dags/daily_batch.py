"""일 배치: 직전 거래일의 데이터를 raw에 적재한다.

- 평일 14:00 KST 실행. 시세는 D+1 영업일 13시 이후 공개되므로 "실행일의 직전 거래일"을 수집한다.
- 실행일이 휴장이면 전체 건너뜀 (시세는 영업일에만 공개).
- 수동 실행 시 target_date 파라미터로 날짜를 지정할 수 있다 (Airflow 3 수동 실행은 logical_date가 None).
- 달력은 예상일 뿐이고, 최종 판단은 API 응답의 데이터 유무로 한다.

1-4에서 DART 공시 수집, 1-5에서 dbt 실행 태스크가 추가된다.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.sdk import Param, dag, task

from ingestion.config import source_config

log = logging.getLogger(__name__)

KST = pendulum.timezone("Asia/Seoul")
WAREHOUSE_CONN_ID = "warehouse_db"
PRICE_CFG = source_config("daily_price")


class EmptyOnTradingDay(RuntimeError):
    """거래일로 예상했는데 0건. 공개 지연이거나 달력이 틀렸다 → 재시도."""


class IncompleteFetch(RuntimeError):
    """API가 알려준 전체 건수만큼 받지 못했다."""


def _warehouse_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()


@dag(
    dag_id="daily_batch",
    schedule="0 14 * * 1-5",
    start_date=pendulum.datetime(2026, 11, 1, tz=KST),  # tz 명시: pendulum 기본값은 UTC
    catchup=False,
    max_active_runs=1,
    params={
        "target_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="수동 실행 시 수집할 날짜(YYYY-MM-DD). 비우면 실행일 기준 직전 거래일.",
        ),
    },
    tags=["batch", "raw"],
    doc_md=__doc__,
)
def daily_batch():
    @task
    def ensure_raw_tables() -> list[str]:
        from ingestion.loader import apply_ddl

        conn = _warehouse_conn()
        try:
            return apply_ddl(conn)
        finally:
            conn.close()

    @task
    def plan_targets(params: dict, dag_run=None) -> list[dict]:
        from ingestion.krx_calendar import plan_targets as plan

        run_date = pendulum.instance(dag_run.run_after).in_timezone(KST).date()
        override = params.get("target_date")
        targets = plan(run_date, dt.date.fromisoformat(override) if override else None)
        if not targets:
            raise AirflowSkipException(f"실행일 {run_date}은 휴장일 → 건너뜀")
        log.info("실행일 %s → 수집 대상 %s", run_date, targets)
        return [{"target_date": t.date.isoformat(), "expected_trading": t.expected_trading} for t in targets]

    @task(
        pool=PRICE_CFG["airflow_pool"],
        retries=int(PRICE_CFG["empty_retries"]),
        retry_delay=dt.timedelta(minutes=int(PRICE_CFG["empty_retry_delay_minutes"])),
        map_index_template="{{ task.op_kwargs['target']['target_date'] }}",
    )
    def collect_daily_price(target: dict, run_id=None, ti=None) -> dict:
        from ingestion.loader import complete_batch, fail_batch, start_batch
        from ingestion.sources.data_go_kr import fetch_daily_prices

        source = "daily_price"
        target_date = dt.date.fromisoformat(target["target_date"])
        expected_trading = bool(target["expected_trading"])
        batch_id = f"{source}__{target_date}__{run_id}__try{ti.try_number}"

        conn = _warehouse_conn()
        try:
            start_batch(conn, batch_id, source, target_date)
            total = None
            try:
                result = fetch_daily_prices(target_date, PRICE_CFG, os.environ.get(PRICE_CFG["service_key_env"], ""))
                total = result.total_count
                n = len(result.records)
                if n == 0 and expected_trading:
                    raise EmptyOnTradingDay(f"{target_date}: 거래일 예상인데 0건 (공개 지연 또는 달력 오류)")
                if n != total:
                    raise IncompleteFetch(f"{target_date}: 전체 {total}건 중 {n}건만 수신 ({result.pages}페이지)")
                loaded = complete_batch(conn, batch_id, source, target_date, result.records, total)
            except Exception as e:
                fail_batch(conn, batch_id, f"{type(e).__name__}: {e}", total)
                raise
        finally:
            conn.close()

        if loaded == 0:
            log.info("%s: 휴장 확인 (달력 휴장 + 0건)", target_date)
        elif not expected_trading:
            log.warning(
                "%s: 달력은 휴장인데 데이터 %d건 → 적재함. krx_calendar_overrides.yaml의 open에 추가 검토",
                target_date, loaded,
            )
        else:
            log.info("%s: %d건 적재 (batch_id=%s)", target_date, loaded, batch_id)
        return {"target_date": target_date.isoformat(), "loaded": loaded, "batch_id": batch_id}

    targets = plan_targets()
    ensure_raw_tables() >> targets
    collect_daily_price.expand(target=targets)


daily_batch()
