"""공공데이터포털 금융위원회_주식시세정보 (getStockPriceInfo_V2) 클라이언트.

응답을 해석하거나 형 변환하지 않는다. items를 받은 그대로 돌려준다.
"""
from __future__ import annotations

import datetime as dt
import time
from dataclasses import dataclass, field
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class DataGoKrError(RuntimeError):
    """API 오류. 메시지에는 인증키가 들어가지 않는다."""


@dataclass
class FetchResult:
    total_count: int
    # (원본 레코드, 그 레코드를 받은 요청 조건) 목록
    records: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    pages: int = 0


def parse_response(body: Any) -> tuple[int, list[dict[str, Any]]]:
    """응답 JSON → (전체 건수, 이번 페이지 레코드).

    - 게이트웨이 오류는 {"OpenAPI_ServiceResponse": {...}} 형태로 온다.
    - 0건이면 items가 빈 문자열("")로 올 수 있다.
    - 1건이면 item이 리스트가 아니라 객체로 올 수 있다.
    """
    if not isinstance(body, dict):
        raise DataGoKrError(f"예상하지 못한 응답 형식: {type(body).__name__}")
    if "OpenAPI_ServiceResponse" in body:
        header = body["OpenAPI_ServiceResponse"].get("cmmMsgHeader", {})
        raise DataGoKrError(
            f"게이트웨이 오류 {header.get('returnReasonCode')}: {header.get('errMsg')} ({header.get('returnAuthMsg')})"
        )
    try:
        response = body["response"]
        header = response["header"]
        if header.get("resultCode") != "00":
            raise DataGoKrError(f"API 오류 {header.get('resultCode')}: {header.get('resultMsg')}")
        resp_body = response["body"]
        total = int(resp_body["totalCount"])
        items = resp_body.get("items") or {}
        item = items.get("item", []) if isinstance(items, dict) else []
    except (KeyError, TypeError, ValueError) as e:
        raise DataGoKrError(f"응답 구조 해석 실패: {e!r}") from None
    if isinstance(item, dict):
        item = [item]
    return total, list(item)


def _session(http_retries: int) -> requests.Session:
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


def fetch_daily_prices(
    target_date: dt.date,
    cfg: dict[str, Any],
    service_key: str,
    session: requests.Session | None = None,
) -> FetchResult:
    """대상 날짜의 시세를 모든 페이지에 걸쳐 받는다."""
    if not service_key:
        raise DataGoKrError(f"환경변수 {cfg.get('service_key_env')}가 비어 있습니다")
    session = session or _session(int(cfg["http_retries"]))
    min_interval = 1.0 / float(cfg["max_requests_per_second"])

    def mask(text: str) -> str:
        return text.replace(service_key, "***")

    result = FetchResult(total_count=0)
    page = 1
    last_call = 0.0
    while True:
        params = {
            "basDt": target_date.strftime("%Y%m%d"),
            "mrktCls": cfg["market"],
            "numOfRows": int(cfg["page_size"]),
            "pageNo": page,
            "resultType": "json",
        }
        wait = min_interval - (time.monotonic() - last_call)
        if wait > 0:
            time.sleep(wait)
        last_call = time.monotonic()
        try:
            resp = session.get(
                cfg["url"], params={"serviceKey": service_key, **params}, timeout=float(cfg["timeout_seconds"])
            )
        except requests.RequestException as e:
            # 예외 메시지에 요청 URL(=인증키)이 들어갈 수 있으므로 가리고, 원래 예외 체인도 끊는다
            raise DataGoKrError(f"요청 실패: {mask(str(e))}") from None
        try:
            body = resp.json()
        except ValueError:
            raise DataGoKrError(f"JSON 아님 (HTTP {resp.status_code}): {mask(resp.text[:200])}") from None

        total, items = parse_response(body)
        result.total_count = total
        result.pages = page
        result.records.extend((item, params) for item in items)

        if not items or len(result.records) >= total:
            break
        page += 1
    return result
