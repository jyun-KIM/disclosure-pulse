"""Jev(TypeSafe) Choice 클라이언트. 문장을 만들지 않고, 정해 준 선택지 중 하나와 선택지별 확률을 돌려준다.

문서: https://docs.typesafe.ai/api/system-one.md, /primitives/choice.md, /api/errors.md (2026-12-25 확인)
"""

from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass
from typing import Any, Callable

import requests

from ingestion.sources.base import masker

RETRYABLE_STATUS = frozenset({429, 529})
ORDERS = ("base", "reversed", "shuffled")


class JevError(RuntimeError):
    """호출 실패. 메시지에는 인증키가 들어가지 않는다."""

    def __init__(self, message: str, *, http_status: int | None = None, response: Any = None):
        super().__init__(message)
        self.http_status = http_status
        self.response = response

    @property
    def is_auth(self) -> bool:
        return self.http_status in (401, 403)


@dataclass(frozen=True)
class JevAnswer:
    response: dict[str, Any]
    http_status: int
    latency_ms: int


def build_request(name: str, types: list[tuple[str, str]], cfg: dict[str, Any], order: str = "base") -> dict[str, Any]:
    """types: (유형, 뜻) 목록. order는 선택지를 늘어놓는 순서로, 답이 순서에 흔들리는지 볼 때만 바꾼다."""
    options = [*types, (cfg["none_option"], cfg["none_definition"])]
    if order == "reversed":
        options.reverse()
    elif order == "shuffled":
        random.Random("jev-order-1").shuffle(options)  # 매번 같은 순서로 섞는다
    elif order != "base":
        raise ValueError(f"모르는 순서: {order}")
    return {
        "model": cfg["model"],
        "state": name,
        "questions": {
            cfg["question"]: {"type": "choice", "instructions": cfg["instructions"], "criteria": dict(options)}
        },
    }


def request_hash(body: dict[str, Any]) -> str:
    # 키를 정렬하지 않는다: 선택지 순서가 다르면 다른 질문이다
    return hashlib.sha256(json.dumps(body, ensure_ascii=False).encode()).hexdigest()


def validate(body: Any, request: dict[str, Any]) -> None:
    """형식이 다르면 저장은 하되 성공으로 세지 않는다."""
    (question, spec), = request["questions"].items()
    try:
        answer = body["answers"][question]
        choice, probs = answer["choice"], answer["probabilities"]
        body["model"], int(body["usage"]["input_tokens"])
        ok = set(probs) == set(spec["criteria"]) and probs[choice] == max(probs.values())
        ok = ok and all(0 <= p <= 1 for p in probs.values()) and abs(sum(probs.values()) - 1) < 0.02
    except (KeyError, TypeError, ValueError) as e:
        raise JevError(f"응답 구조 해석 실패: {e!r}", http_status=200, response=body) from None
    if not ok:
        raise JevError("선택지나 확률이 요청과 맞지 않음", http_status=200, response=body)


def _retry_after(resp: requests.Response) -> float | None:
    try:
        return min(60.0, max(0.0, float(resp.headers.get("retry-after", ""))))
    except ValueError:
        return None


def ask(
    request: dict[str, Any],
    cfg: dict[str, Any],
    api_key: str,
    session: requests.Session,
    sleep: Callable[[float], None] = time.sleep,
) -> JevAnswer:
    mask = masker(api_key)
    attempts = int(cfg["max_attempts"])
    for attempt in range(1, attempts + 1):
        wait = float(cfg["backoff_seconds"]) * 2 ** (attempt - 1)
        started = time.monotonic()
        try:
            resp = session.post(cfg["url"], json=request, headers={"Authorization": f"Bearer {api_key}"},
                                timeout=float(cfg["timeout_seconds"]))
        except requests.RequestException as e:
            error = JevError(f"요청 실패: {mask(str(e))}")
        else:
            latency = int((time.monotonic() - started) * 1000)
            if resp.status_code == 200:
                try:
                    body = resp.json()
                except ValueError:
                    raise JevError(f"JSON 아님: {mask(resp.text[:200])}", http_status=200) from None
                validate(body, request)
                return JevAnswer(body, resp.status_code, latency)
            error = JevError(f"HTTP {resp.status_code}: {mask(resp.text[:300])}", http_status=resp.status_code)
            if resp.status_code not in RETRYABLE_STATUS:
                raise error
            wait = _retry_after(resp) or wait
        if attempt == attempts:
            raise error
        sleep(wait)
    raise AssertionError("도달하지 않음")
