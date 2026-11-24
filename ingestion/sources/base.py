"""소스 클라이언트 공통 부품: 수집 결과 형식, HTTP 세션, 초당 호출 제한, 인증키 가리기."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


@dataclass
class FetchResult:
    total_count: int
    # (원본 레코드, 그 레코드를 받은 요청 조건) 목록. 요청 조건에 인증키는 넣지 않는다.
    records: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    pages: int = 0


def build_session(http_retries: int) -> requests.Session:
    """네트워크 오류·429·5xx는 그 자리에서 재시도하는 세션."""
    s = requests.Session()
    retry = Retry(
        total=http_retries,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


class RateLimiter:
    """호출 사이 최소 간격을 지킨다 (단일 태스크 안의 순차 호출용, 동시 호출 제한은 Airflow pool)."""

    def __init__(self, max_per_second: float):
        self.min_interval = 1.0 / float(max_per_second)
        self._last = 0.0

    def wait(self) -> None:
        delay = self.min_interval - (time.monotonic() - self._last)
        if delay > 0:
            time.sleep(delay)
        self._last = time.monotonic()


def masker(secret: str):
    """문자열에서 인증키를 ***로 바꾸는 함수. 예외 메시지에 요청 URL(=키)이 섞여 들어오는 경우 대비."""
    return lambda text: text.replace(secret, "***") if secret else text
