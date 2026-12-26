"""클라우드 배치의 알림: Slack(실패했을 때)과 외부 생존 신호(Healthchecks.io).

- 둘 다 실패해도 예외를 던지지 않는다. 알림 때문에 배치 결과가 바뀌면 안 된다.
- 주소 자체가 비밀값이다. 오류에 주소가 섞일 수 있어 로그에는 오류의 종류만 남긴다.
"""
from __future__ import annotations

import logging
import os
from typing import Any, Callable, Mapping

import requests

from dags.common.alerts import MAX_ERROR_CHARS, _slack_escape, mask_secrets

log = logging.getLogger(__name__)

SLACK_ENV = "SLACK_WEBHOOK_URL"
PING_ENV = "HEALTHCHECKS_PING_URL"
TIMEOUT_SECONDS = 10
ATTEMPTS = 3


def failure_message(run_date: str, execution: str, failures: Mapping[str, str]) -> str:
    lines = [f":rotating_light: *클라우드 일 배치* 실패 (실행일 {run_date} KST)"]
    for step, error in failures.items():
        text = mask_secrets(error)
        text = text if len(text) <= MAX_ERROR_CHARS else text[:MAX_ERROR_CHARS] + " …(생략)"
        lines.append(f"• `{step}`: {_slack_escape(text)}")
    lines.append(f"• Cloud Run 실행: `{execution}`")
    return "\n".join(lines)


def _call(name: str, env: str, send: Callable[[str], Any]) -> bool:
    url = os.environ.get(env, "").strip()
    if not url:
        log.warning("%s: 환경변수 %s가 비어 있어 보내지 않음", name, env)
        return False
    for attempt in range(1, ATTEMPTS + 1):
        try:
            send(url).raise_for_status()
            log.info("%s: 보냄", name)
            return True
        except requests.RequestException as e:
            status = getattr(e.response, "status_code", None)
            log.warning("%s: 전송 실패 %d/%d (%s, HTTP %s)", name, attempt, ATTEMPTS, type(e).__name__, status)
    return False


def send_slack(text: str) -> bool:
    return _call("Slack 알림", SLACK_ENV, lambda url: requests.post(url, json={"text": text}, timeout=TIMEOUT_SECONDS))


def ping(success: bool) -> bool:
    """성공이면 살아 있다는 신호, 실패면 /fail. 아무 신호도 없으면 Healthchecks.io가 스스로 알린다."""
    suffix = "" if success else "/fail"
    return _call("생존 신호", PING_ENV, lambda url: requests.get(url.rstrip("/") + suffix, timeout=TIMEOUT_SECONDS))
