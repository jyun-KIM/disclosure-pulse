"""파이프라인 알림: 태스크가 재시도를 모두 쓰고 최종 실패하면 Slack으로 알린다.

- 언제: 태스크의 `on_failure_callback`. Airflow는 재시도가 남아 있으면 `on_retry_callback`을,
  재시도를 모두 쓴 최종 실패에서만 `on_failure_callback`을 부른다 → 재시도마다 알림이 가지 않는다.
- 전송: Slack provider의 `SlackWebhookHook` (Connection `slack_alert`). compose가 `.env`의
  `SLACK_WEBHOOK_URL`로 Connection을 만든다. Connection 비밀번호는 Airflow가 로그에서 ***로 가린다.
- 웹훅이 비어 있으면 보내지 않고 같은 내용을 로그로만 남긴다.
- 알림 전송이 실패해도 예외를 밖으로 던지지 않는다 (원래 태스크의 실패 원인을 가리지 않게).
- 메시지 조립은 Airflow 없이 테스트할 수 있는 순수 함수 (tests/test_alerts.py).
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)

SLACK_CONN_ID = "slack_alert"
KST = ZoneInfo("Asia/Seoul")
MAX_ERROR_CHARS = 600
# 메시지는 레포 밖(Slack)으로 나간다. 수집 코드가 이미 인증키를 가리지만, 혹시 섞여 들어온 경우를 한 번 더 가린다.
SECRET_ENVS = ("DART_API_KEY", "DATA_GO_KR_SERVICE_KEY", "TYPESAFE_API_KEY")


@dataclass(frozen=True)
class FailureInfo:
    dag_id: str
    task_id: str
    source: str
    target_date: str | None  # 매핑 태스크면 그 대상 날짜, 아니면 수동 실행 파라미터
    run_date_kst: str | None  # 실행일 (dag_run.run_after, KST)
    run_id: str
    try_number: int
    max_tries: int
    error: str
    log_url: str


def _slack_escape(text: str) -> str:
    """Slack mrkdwn에서 특수 의미가 있는 문자만 바꾼다 (오류 메시지의 <, > 가 링크로 해석되지 않게)."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def mask_secrets(text: str, env: Mapping[str, str] | None = None) -> str:
    env = os.environ if env is None else env
    for name in SECRET_ENVS:
        secret = env.get(name)
        if secret:
            text = text.replace(secret, "***")
    return text


def describe_error(exc: BaseException | None, env: Mapping[str, str] | None = None) -> str:
    if exc is None:
        return "(예외 정보 없음: 프로세스가 죽었거나 외부에서 실패 처리됨, 로그 확인)"
    text = mask_secrets(f"{type(exc).__name__}: {exc}", env)
    if len(text) > MAX_ERROR_CHARS:
        text = text[:MAX_ERROR_CHARS] + " …(생략)"
    return text


def format_failure_message(info: FailureInfo) -> str:
    return "\n".join([
        f":red_circle: *{info.dag_id}* 최종 실패 — `{info.task_id}`",
        f"• 대상 날짜: {info.target_date or '-'} (실행일 {info.run_date_kst or '-'} KST)",
        f"• 소스: {info.source}",
        f"• 시도: {info.try_number}/{info.max_tries + 1} (재시도 모두 소진)",
        f"• 오류: {_slack_escape(info.error)}",
        f"• 로그: <{info.log_url}|Airflow에서 보기>",
        f"• run_id: `{info.run_id}`",
    ])


def failure_info_from_context(context: Mapping[str, Any], source_by_task: Mapping[str, str]) -> FailureInfo:
    ti = context["ti"]
    dag_run = context.get("dag_run")
    run_after = getattr(dag_run, "run_after", None)
    params = context.get("params") or {}
    return FailureInfo(
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        source=source_by_task.get(ti.task_id, "-"),
        # 매핑 태스크는 map_index_template로 렌더링한 대상 날짜가 rendered_map_index에 들어 있다
        target_date=getattr(ti, "rendered_map_index", None) or params.get("target_date"),
        run_date_kst=run_after.astimezone(KST).date().isoformat() if run_after else None,
        run_id=ti.run_id,
        try_number=ti.try_number,
        max_tries=ti.max_tries,
        error=describe_error(context.get("exception")),
        log_url=ti.log_url,
    )


def send_alert(text: str, conn_id: str = SLACK_CONN_ID) -> bool:
    """Slack으로 보낸다. 웹훅이 없거나 전송이 실패하면 로그로만 남기고 False. 예외는 던지지 않는다."""
    try:
        from airflow.sdk import BaseHook

        configured = bool(BaseHook.get_connection(conn_id).password)
    except Exception:  # Connection 자체가 없음
        configured = False
    if not configured:
        log.warning("Slack 웹훅 미설정(Connection %s) → 알림을 로그로만 남김\n%s", conn_id, text)
        return False

    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

        SlackWebhookHook(slack_webhook_conn_id=conn_id).send(text=text)
    except Exception as e:
        # 오류 메시지에 웹훅 경로(=비밀값 일부)가 섞일 수 있어 종류만 남긴다
        log.error("Slack 알림 전송 실패(%s) → 알림을 로그로만 남김\n%s", type(e).__name__, text)
        return False
    log.info("Slack 알림 전송 완료 (Connection %s)", conn_id)
    return True


def task_failure_alert(source_by_task: Mapping[str, str], conn_id: str = SLACK_CONN_ID) -> Callable[[dict], None]:
    """`on_failure_callback`용 함수를 만든다. source_by_task: 태스크 ID → 메시지에 표시할 소스 이름."""

    def _callback(context: dict) -> None:
        try:
            text = format_failure_message(failure_info_from_context(context, source_by_task))
        except Exception:
            log.exception("실패 알림 메시지 조립 실패 → 최소 정보로 보냄")
            ti = context.get("ti")
            text = f":red_circle: 태스크 최종 실패: {getattr(ti, 'dag_id', '?')}.{getattr(ti, 'task_id', '?')} (상세는 Airflow 로그)"
        send_alert(text, conn_id)

    return _callback


def format_run_failure_message(dag_run: Any, failed_tasks: list[Any], run_date_kst: str | None) -> str:
    """감시 태스크가 보내는 DAG 실행 단위 실패 요약을 만든다."""
    lines = [
        f":rotating_light: *{getattr(dag_run, 'dag_id', None) or 'daily_batch'}* 실행 실패 요약",
        f"• 실행일: {run_date_kst or '-'} KST",
        f"• run_id: `{getattr(dag_run, 'run_id', '-')}`",
        f"• 실패 태스크: {len(failed_tasks)}개",
    ]
    for failed in failed_tasks:
        map_index = getattr(failed, "map_index", -1)
        suffix = f" (map_index={map_index})" if map_index not in (-1, None) else ""
        lines.append(f"  • `{getattr(failed, 'task_id', '?')}`{suffix}")
    return "\n".join(lines)


def failed_tasks_in_run(ti: Any, run_id: str) -> list[SimpleNamespace]:
    """같은 실행에서 최종 실패한 태스크 목록 (자기 자신 제외).

    Airflow 3 태스크는 메타 DB에 직접 접근하지 못한다. 그래서 context의 dag_run에는
    `get_task_instances()`가 없고, Task SDK가 실행 API를 거쳐 주는 breadcrumbs
    (끝난 태스크의 task_id·map_index·state)를 쓴다. get_task_states()는 매핑 태스크를
    "task_id_번호" 문자열로 합쳐 돌려줘서 task_id에 '_'가 있으면 다시 나눌 수 없다.
    """
    failed = []
    for crumb in ti.get_task_breadcrumbs(dag_id=ti.dag_id, run_id=run_id):
        state = crumb.get("state")
        if getattr(state, "value", state) != "failed" or crumb.get("task_id") == ti.task_id:
            continue
        failed.append(SimpleNamespace(task_id=crumb.get("task_id"), map_index=crumb.get("map_index", -1)))
    return failed


def run_failure_alert(conn_id: str = SLACK_CONN_ID) -> Callable[[dict], None]:
    """감시 태스크용 callback. 실행마다 실패 태스크 요약을 한 번 보낸다."""

    def _callback(context: dict) -> None:
        try:
            dag_run = context["dag_run"]
            failed_tasks = failed_tasks_in_run(context["ti"], dag_run.run_id)
            run_after = getattr(dag_run, "run_after", None)
            run_date_kst = run_after.astimezone(KST).date().isoformat() if run_after else None
            text = format_run_failure_message(dag_run, failed_tasks, run_date_kst)
        except Exception:
            log.exception("실행 실패 요약 조립 실패 → 최소 정보로 보냄")
            ti = context.get("ti")
            text = f":rotating_light: DAG 실행 실패: {getattr(ti, 'dag_id', '?')} (실패 태스크 목록은 Airflow 로그)"
        send_alert(text, conn_id)

    return _callback
