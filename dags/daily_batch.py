"""일 배치: 직전 거래일의 시세와 그 사이 공시를 raw에 적재한다.

- 평일 14:00 KST 실행. 시세는 D+1 영업일 13시 이후 공개되므로 "실행일의 직전 거래일"을 수집한다.
- 공시(DART)는 직전 거래일부터 실행일 전날까지 주말 포함 모든 날을 수집한다.
- 실행일이 휴장이면 전체 건너뜀 (다음 거래일 실행이 그 사이 날짜를 함께 받는다).
- 수동 실행 시 target_date 파라미터로 날짜를 지정할 수 있다 (Airflow 3 수동 실행은 logical_date가 None).
- 달력은 예상일 뿐이고, 최종 판단은 API 응답의 데이터 유무로 한다 (ingestion/collect.py).

- 수집이 끝나면 dbt build로 staging(뷰)·테스트를 갱신한다. 한쪽 수집이 끝내 실패해도 실행해서
  성공한 쪽은 반영한다 (trigger_rule=all_done). 이때도 DAG 실행은 실패로 남는다.
- 태스크가 재시도를 모두 쓰고 최종 실패하면 Slack으로 알린다 (dags/common/alerts.py, 재시도마다 보내지 않음).
- catchup=True: Mac/Docker가 꺼져 놓친 스케줄은 다시 켰을 때 날짜별 실행으로 차례로 메운다 (max_active_runs=1).
- 수집 뒤 빈 날 점검: 받았어야 할 날짜에 성공한 배치가 없으면 실패 → 알림 (ingestion/gaps.py).
- 마지막 감시 태스크: 앞에서 하나라도 실패하면 실패해서 DAG 실행도 실패로 남긴다.
  (말단이 all_done인 dbt_build뿐이면 수집이 실패해도 dbt가 성공하면 실행 전체가 "성공"이 됐다)
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from dags.common.alerts import run_failure_alert, task_failure_alert
from ingestion.config import load_yaml, source_config

log = logging.getLogger(__name__)

KST = pendulum.timezone("Asia/Seoul")
WAREHOUSE_CONN_ID = "warehouse_db"
PRICE_CFG = source_config("daily_price")
DART_CFG = source_config("dart_disclosure")
GAP_CFG = load_yaml("monitoring.yaml")["gap_check"]
DDL_CFG = load_yaml("monitoring.yaml")["ddl"]
TASK_CFG = load_yaml("monitoring.yaml")["task"]
DBT_CFG = load_yaml("monitoring.yaml")["dbt"]
DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/opt/dbt-venv/bin/dbt"  # Airflow와 분리된 dbt 전용 가상환경 (Dockerfile)
# 실패 알림에 표시할 소스 이름 (태스크 ID → 소스). 없는 태스크는 '-'
SOURCE_BY_TASK = {
    "collect_daily_price": "daily_price",
    "collect_dart_disclosure": "dart_disclosure",
    "dbt_build": "dbt",
    "check_collection_gaps": "전체 (빈 날 점검)",
}
# 스트리밍 모델은 뺀다: 스트리밍을 켜지 않아 raw 테이블이 없거나 문제가 있어도 공시 분석은 계속되게
DBT_BUILD_CMD = (
    f"{DBT_BIN} --no-use-colors build --exclude tag:streaming"
    " --profiles-dir . --target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
)


def _warehouse_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()


def _collect(source: str, target: dict, fetch, run_id: str, try_number: int) -> dict:
    """수집 1회를 실행하고 결과를 로그로 남긴다. 판정 규칙은 ingestion.collect.run_collection."""
    from ingestion.collect import batch_id_for, is_non_retryable_error, run_collection

    target_date = dt.date.fromisoformat(target["target_date"])
    batch_id = batch_id_for(source, target_date, run_id, try_number)
    conn = _warehouse_conn()
    try:
        try:
            out = run_collection(conn, source, batch_id, target_date, bool(target["expected_trading"]), fetch)
        except Exception as exc:
            if is_non_retryable_error(exc):
                # 남은 Airflow 재시도를 건너뛰고 즉시 최종 실패시킨다.
                raise AirflowFailException(str(exc)) from exc
            raise
    finally:
        conn.close()

    if out.loaded == 0:
        log.info("%s %s: 휴장 확인 (달력 휴장 + 0건)", source, target_date)
    elif out.calendar_mismatch and source == "daily_price":
        log.warning(
            "%s: 달력은 휴장인데 시세 %d건 → 적재함. krx_calendar_overrides.yaml의 open에 추가 검토",
            target_date, out.loaded,
        )
    else:
        log.info("%s %s: %d건 적재 (batch_id=%s)", source, target_date, out.loaded, batch_id)
    return {"target_date": target_date.isoformat(), "loaded": out.loaded, "batch_id": batch_id}


def _plan(params: dict, dag_run, include_weekends: bool) -> list[dict]:
    """실행일(KST) 기준 수집 대상. 실행일이 휴장이면 건너뜀 (다음 거래일 실행이 그 사이를 함께 받는다)."""
    from ingestion.krx_calendar import plan_targets

    run_date = pendulum.instance(dag_run.run_after).in_timezone(KST).date()
    override = params.get("target_date")
    targets = plan_targets(run_date, dt.date.fromisoformat(override) if override else None, include_weekends)
    if not targets:
        raise AirflowSkipException(f"실행일 {run_date}은 휴장일 → 건너뜀")
    log.info("실행일 %s → 수집 대상 %s", run_date, targets)
    return [{"target_date": t.date.isoformat(), "expected_trading": t.expected_trading} for t in targets]


def _retry_kwargs(cfg: dict) -> dict:
    return {
        "pool": cfg["airflow_pool"],
        "retries": int(cfg["empty_retries"]),
        "retry_delay": dt.timedelta(minutes=int(cfg["empty_retry_delay_minutes"])),
        "map_index_template": "{{ task.op_kwargs['target']['target_date'] }}",
    }


@dag(
    dag_id="daily_batch",
    schedule="0 14 * * 1-5",
    start_date=pendulum.datetime(2026, 11, 1, tz=KST),  # tz 명시: pendulum 기본값은 UTC
    # 놓친 스케줄(머신 꺼짐 등)을 날짜별 실행으로 메운다. 각 실행은 자기 run_after 기준으로 대상 날짜를 계산한다.
    catchup=True,
    max_active_runs=1,
    # 모든 태스크에 적용. 재시도가 남아 있으면 불리지 않고 최종 실패에서만 불린다.
    default_args={
        "on_failure_callback": task_failure_alert(SOURCE_BY_TASK),
        "execution_timeout": dt.timedelta(minutes=int(TASK_CFG["execution_timeout_minutes"])),
    },
    params={
        "target_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="수동 실행 시 수집할 날짜(YYYY-MM-DD). 비우면 실행일 기준 직전 거래일(공시는 그 사이 모든 날).",
        ),
    },
    tags=["batch", "raw"],
    doc_md=__doc__,
)
def daily_batch():
    @task(
        retries=int(DDL_CFG["retries"]),
        retry_delay=dt.timedelta(minutes=int(DDL_CFG["retry_delay_minutes"])),
    )
    def ensure_raw_tables() -> list[str]:
        from ingestion.loader import apply_ddl

        conn = _warehouse_conn()
        try:
            return apply_ddl(conn, lock_timeout_seconds=int(DDL_CFG["lock_timeout_seconds"]))
        finally:
            conn.close()

    # 소스별로 대상 날짜 계획 태스크를 따로 둔다. (dict 반환값의 키별로는 동적 매핑을 할 수 없다)
    @task
    def plan_price_targets(params: dict, dag_run=None) -> list[dict]:
        return _plan(params, dag_run, include_weekends=False)

    @task
    def plan_dart_targets(params: dict, dag_run=None) -> list[dict]:
        return _plan(params, dag_run, include_weekends=True)

    @task(**_retry_kwargs(PRICE_CFG))
    def collect_daily_price(target: dict, run_id=None, ti=None) -> dict:
        from ingestion.sources.data_go_kr import fetch_daily_prices

        key = os.environ.get(PRICE_CFG["service_key_env"], "")
        return _collect("daily_price", target, lambda d: fetch_daily_prices(d, PRICE_CFG, key), run_id, ti.try_number)

    @task(**_retry_kwargs(DART_CFG))
    def collect_dart_disclosure(target: dict, run_id=None, ti=None) -> dict:
        from ingestion.sources.dart import fetch_disclosures

        key = os.environ.get(DART_CFG["api_key_env"], "")
        return _collect("dart_disclosure", target, lambda d: fetch_disclosures(d, DART_CFG, key), run_id, ti.try_number)

    # 재시도: 절전에서 깨어난 직후 heartbeat timeout으로 죽는 일이 있었다
    @task.bash(
        trigger_rule="all_done",
        cwd=DBT_PROJECT_DIR,
        retries=int(DBT_CFG["retries"]),
        retry_delay=dt.timedelta(minutes=int(DBT_CFG["retry_delay_minutes"])),
    )
    def dbt_build(dag_run=None) -> str:
        # 백필 실행에서는 건너뛴다: 수백 개 날짜마다 mart 전체를 다시 만들 필요가 없고,
        # 백필이 끝난 뒤 한 번만 실행하면 결과가 같다 (dbt는 raw 전체에서 매번 다시 만듦).
        # BashOperator는 종료 코드 99를 "건너뜀(skipped)"으로 처리한다.
        if dag_run is not None and dag_run.run_type == "backfill":
            return 'echo "백필 실행: dbt는 백필 후 한 번만 실행" && exit 99'
        # target/logs는 컨테이너 임시 경로에 둔다 (마운트된 레포 폴더를 더럽히지 않게)
        return DBT_BUILD_CMD

    @task(trigger_rule="all_done")
    def check_collection_gaps(dag_run=None) -> int:
        """받았어야 할 날짜에 성공한 수집 배치가 없으면 실패 → 2-1 알림이 빈 날 목록과 복구 명령을 보낸다."""
        from ingestion.gaps import check_gaps

        # 백필은 여러 날짜를 동시에 채우는 중이라 아직 안 끝난 날을 빈 날로 오인한다 → 백필 후 정규 실행이 점검
        if dag_run is not None and dag_run.run_type == "backfill":
            raise AirflowSkipException("백필 실행: 빈 날 점검은 정규 실행에서")
        run_date = pendulum.instance(dag_run.run_after).in_timezone(KST).date()
        start = dt.date.fromisoformat(str(GAP_CFG["start_date"]))
        conn = _warehouse_conn()
        try:
            checked = check_gaps(conn, start, run_date, int(GAP_CFG["max_listed_dates"]))
        finally:
            conn.close()
        log.info("빈 날 없음: %s부터 실행일 %s 이전 몫까지 (거래일 %d일)", start, run_date, checked)
        return checked

    # 감시(watcher) 태스크: 앞에서 하나라도 실패하면 실행되어 실패한다 → DAG 실행이 실패로 남는다.
    # 원인 태스크의 상세 알림과 별도로, 실행 단위 실패 요약을 한 건 보낸다.
    @task(trigger_rule="one_failed", retries=0, on_failure_callback=run_failure_alert())
    def fail_run_if_any_task_failed() -> None:
        raise RuntimeError("앞선 태스크 중 실패가 있음 → DAG 실행을 실패로 표시 (원인은 실패한 태스크의 로그·알림)")

    raw_tables = ensure_raw_tables()
    price_targets, dart_targets = plan_price_targets(), plan_dart_targets()
    raw_tables >> [price_targets, dart_targets]
    collected = [
        collect_daily_price.expand(target=price_targets),
        collect_dart_disclosure.expand(target=dart_targets),
    ]
    dbt, gaps = dbt_build(), check_collection_gaps()
    collected >> dbt
    collected >> gaps
    [raw_tables, price_targets, dart_targets, *collected, dbt, gaps] >> fail_run_if_any_task_failed()


daily_batch()
