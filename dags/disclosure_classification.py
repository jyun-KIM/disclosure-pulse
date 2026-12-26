"""룰이 못 붙인 공시 유형을 Jev에 묻는다.

- daily_batch와 DAG를 나눈 이유: Jev가 멈추거나 키가 만료돼도 공시 분석은 그대로 끝나야 한다.
  daily_batch는 이 DAG를 기다리지 않고, 답이 없는 이름은 '미분류'로 둔 채 진행한다.
- 여기서 dbt를 돌리지 않는다. 받은 답은 다음 daily_batch의 dbt가 반영한다. 처음 보는 보고서명은 드물고
  5일 수익률이 나오려면 어차피 6거래일이 걸려, 하루 늦는 것보다 두 dbt가 겹치지 않는 편이 낫다.
- 평일 17:00 KST: 14시에 시작한 daily_batch가 재시도까지 대개 끝난 시각. 아직 안 끝났으면 다음 날 묻는다.
- 새 이름이 없으면 호출 0건으로 끝난다.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.sdk import dag, task

from dags.common.alerts import task_failure_alert

log = logging.getLogger(__name__)

KST = pendulum.timezone("Asia/Seoul")
WAREHOUSE_CONN_ID = "warehouse_db"


@dag(
    dag_id="disclosure_classification",
    schedule="0 17 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 25, tz=KST),
    catchup=False,  # 밀린 이름은 다음 실행이 한꺼번에 묻는다
    max_active_runs=1,
    default_args={
        "on_failure_callback": task_failure_alert({"ask_jev": "Jev 분류"}),
        "execution_timeout": dt.timedelta(minutes=30),
    },
    tags=["classification"],
    doc_md=__doc__,
)
def disclosure_classification():
    # 다시 시도해도 이미 받은 답은 묻지 않으므로 비용이 두 번 들지 않는다
    @task(retries=2, retry_delay=dt.timedelta(minutes=10))
    def ask_jev() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from airflow.sdk.exceptions import AirflowFailException

        from ingestion.classify import classify, load_config, pending_names

        cfg = load_config()
        key = os.environ.get(cfg["api_key_env"], "")
        if not key:
            raise AirflowFailException(f"환경변수 {cfg['api_key_env']}가 비어 있습니다")
        conn = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()
        try:
            result = classify(conn, pending_names(conn), cfg, key)
        finally:
            conn.close()
        log.info("%s", result)
        if result.stopped or result.failed:
            message = f"물음 {result.asked}, 실패 {result.failed}, 못 물음 {result.left}. {result.stopped}"
            if result.stopped.startswith(("인증", "비용")):
                raise AirflowFailException(message)  # 다시 해도 같다
            raise RuntimeError(message)
        return {"asked": result.asked, "skipped": result.skipped, "input_tokens": result.input_tokens}

    ask_jev()


disclosure_classification()
