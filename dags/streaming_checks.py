"""스트리밍 점검. 수집(프로듀서·컨슈머)은 Airflow 밖에서 돌고, 여기서는 바깥에서 지켜보기만 한다.

- streaming_monitor (10분마다): 90초 동안 Kafka에 새 체결이 들어오는지, 저장이 밀리는지, 중복·거부를 잰다.
  상태가 **바뀔 때만** Slack으로 알린다. (streaming/monitor.py)
- streaming_reconcile (매시 20분): 스트리밍 dbt로 staging을 갱신하고, 지난번에 이어 업비트 REST와 대조하고,
  빠진 체결을 raw.upbit_trade_backfill에 채운다.
  설명되지 않는 유실이 있으면 실패 → 실패 알림. (tools/reconcile_trades.py)

일 배치(daily_batch)와 DAG를 나눈 이유: 스트리밍 문제로 공시 분석이 멈추거나, 그 반대가 되지 않게.
catchup=False: 놓친 점검을 나중에 여러 번 돌려도 의미가 없다. 대조는 "지난번 끝"부터 이어서 하므로 빈틈이 없다.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.sdk import dag, task

from dags.common.alerts import send_alert, task_failure_alert

log = logging.getLogger(__name__)

KST = pendulum.timezone("Asia/Seoul")
DBT_BUILD_CMD = (
    "/opt/dbt-venv/bin/dbt --no-use-colors build --select tag:streaming"
    # 일 배치 dbt와 동시에 돌 수 있어 산출물 경로를 나눈다
    " --profiles-dir . --target-path /tmp/dbt_streaming/target --log-path /tmp/dbt_streaming/logs"
)
COMMON = {
    "start_date": pendulum.datetime(2026, 12, 25, tz=KST),
    "catchup": False,
    "max_active_runs": 1,
    "tags": ["streaming"],
    "doc_md": __doc__,
}


def _default_args(minutes: int) -> dict:
    return {
        "on_failure_callback": task_failure_alert(
            {"measure": "스트리밍 점검", "dbt_build_streaming": "스트리밍 dbt", "reconcile": "업비트 REST 대조"}
        ),
        "execution_timeout": dt.timedelta(minutes=minutes),
    }


def _config() -> dict:
    import yaml

    from streaming.common import MONITOR_CONFIG

    return yaml.safe_load(MONITOR_CONFIG.read_text(encoding="utf-8"))


@dag(dag_id="streaming_monitor", schedule="*/10 * * * *", default_args=_default_args(9), **COMMON)
def streaming_monitor():
    @task
    def measure() -> dict:
        from streaming.common import warehouse_connect
        from streaming.monitor import run

        with warehouse_connect("streaming-monitor") as conn:
            m, alert = run(conn, _config(), os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        log.info("%s", m)
        if alert:
            send_alert(alert)
        return {"produced": m.produced, "lag": m.last and m.last.lag, "loaded": m.loaded, "problems": m.problems}

    measure()


@dag(dag_id="streaming_reconcile", schedule="20 * * * *", default_args=_default_args(50), **COMMON)
def streaming_reconcile():
    @task.bash(cwd="/opt/airflow/dbt")
    def dbt_build_streaming() -> str:
        return DBT_BUILD_CMD

    # dbt 테스트가 실패해도 대조는 한다. 대조에 필요한 구간 뷰는 이전 실행이 만든 것이 남아 있다.
    @task(trigger_rule="all_done", retries=2, retry_delay=dt.timedelta(minutes=2))
    def reconcile() -> dict:
        from airflow.sdk.exceptions import AirflowFailException

        from streaming.common import apply_ddl, warehouse_connect
        from tools.reconcile_trades import describe_unexplained, reconcile_pending

        with warehouse_connect("streaming-reconcile") as conn:
            apply_ddl(conn, "04_*.sql")
            apply_ddl(conn, "05_*.sql")
            result = reconcile_pending(conn, _config()["reconcile"])
        log.info("대조 %s ~ %s: REST %d건, 누락 %d건, 채움 %d건", *(result[k] for k in ("from", "to", "rest", "missing", "filled")))
        if lost := result["unexplained"]:
            # 다시 해도 같은 결과이므로 재시도하지 않는다. 다음 실행은 그다음 구간부터 대조한다.
            raise AirflowFailException(
                f"설명되지 않는 유실 {len(lost)}건 (REST {result['rest']}건 중): " + ", ".join(describe_unexplained(lost, 5))
            )
        return {"rest": result["rest"], "missing": result["missing"], "filled": result["filled"]}

    # 앞의 dbt가 실패하면 대조가 성공해도 실행은 실패로 남긴다 (2-2와 같은 감시 태스크)
    @task(trigger_rule="one_failed", retries=0, on_failure_callback=None)
    def fail_run_if_any_task_failed() -> None:
        raise RuntimeError("앞선 태스크 중 실패가 있음 (원인은 그 태스크의 로그·알림)")

    built, checked = dbt_build_streaming(), reconcile()
    built >> checked
    [built, checked] >> fail_run_if_any_task_failed()


streaming_monitor()
streaming_reconcile()
