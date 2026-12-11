"""DART OpenAPI 공시검색(list.json) 클라이언트.

하루치(bgn_de = end_de = 대상 날짜) 공시 목록을 모든 페이지에 걸쳐 받는다.
응답 레코드는 해석하지 않고 그대로 돌려준다 (보고서명 끝 공백, 정정 접두어 등은 staging에서 처리).

- last_reprt_at=N: 정정 전 원공시를 포함한 모든 버전. Y(최종본만)는 나중에 정정되면 결과가 바뀌어
  같은 날짜를 다시 받으면 다른 답이 나온다. N은 날짜별 결과가 고정된다.
- 비고(rm)에 '정'이 붙는 것(이후 정정됨)은 받은 시점 기준이라 바뀔 수 있다. 그대로 저장만 한다.
"""
from __future__ import annotations

import datetime as dt
from typing import Any

import requests

from ingestion.sources.base import FetchResult, RateLimiter, build_session, masker

OK = "000"
NO_DATA = "013"  # 조회된 데이터가 없음 → 오류가 아니라 0건
# 인증·권한·요청 형식·일일 한도 오류. 같은 요청을 반복해도 해결되지 않는다.
NON_RETRYABLE_STATUS = frozenset({"010", "011", "012", "020", "100", "101"})


class DartError(RuntimeError):
    """API 오류. 메시지에는 인증키가 들어가지 않는다."""

    def __init__(self, message: str, *, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


def parse_response(body: Any) -> tuple[int, int, list[dict[str, Any]]]:
    """응답 JSON → (전체 건수, 전체 페이지 수, 이번 페이지 레코드).

    DART는 HTTP 200에 status 코드로 오류를 알린다 (010 미등록 키, 020 요청 제한 초과, 800 점검 등).
    """
    if not isinstance(body, dict) or "status" not in body:
        raise DartError(f"예상하지 못한 응답 형식: {str(body)[:200]}")
    status = body["status"]
    if status == NO_DATA:
        return 0, 0, []
    if status != OK:
        raise DartError(
            f"API 오류 {status}: {body.get('message')}",
            retryable=status not in NON_RETRYABLE_STATUS,
        )
    try:
        return int(body["total_count"]), int(body["total_page"]), list(body.get("list") or [])
    except (KeyError, TypeError, ValueError) as e:
        raise DartError(f"응답 구조 해석 실패: {e!r}") from None


def fetch_disclosures(
    target_date: dt.date,
    cfg: dict[str, Any],
    api_key: str,
    session: requests.Session | None = None,
) -> FetchResult:
    """대상 날짜(접수일)의 공시 목록을 모든 페이지에 걸쳐 받는다."""
    if not api_key:
        raise DartError(f"환경변수 {cfg.get('api_key_env')}가 비어 있습니다", retryable=False)
    session = session or build_session(int(cfg["http_retries"]))
    limiter = RateLimiter(cfg["max_requests_per_second"])
    mask = masker(api_key)

    result = FetchResult(total_count=0)
    day = target_date.strftime("%Y%m%d")
    page = 1
    while True:
        params = {
            "bgn_de": day,
            "end_de": day,
            "corp_cls": cfg["corp_cls"],
            "last_reprt_at": cfg["last_reprt_at"],
            "page_no": page,
            "page_count": int(cfg["page_size"]),
        }
        limiter.wait()
        try:
            resp = session.get(cfg["url"], params={"crtfc_key": api_key, **params}, timeout=float(cfg["timeout_seconds"]))
        except requests.RequestException as e:
            raise DartError(f"요청 실패: {mask(str(e))}") from None
        try:
            body = resp.json()
        except ValueError:
            raise DartError(f"JSON 아님 (HTTP {resp.status_code}): {mask(resp.text[:200])}") from None

        total, total_page, items = parse_response(body)
        result.total_count = total
        result.pages = page
        result.records.extend((item, params) for item in items)
        if not items or page >= total_page:
            break
        page += 1

    # 페이지를 넘기는 사이 정렬이 흔들리면 한 건이 두 페이지에 걸쳐 나오고 다른 한 건은 빠진다.
    # 이때 건수는 전체 건수와 같아 보이므로 접수번호 개수로 따로 확인한다.
    distinct = len({rec.get("rcept_no") for rec, _ in result.records})
    if distinct != len(result.records):
        raise DartError(f"{target_date}: 페이지 사이 중복 {len(result.records) - distinct}건 (같은 수만큼 누락 가능)")
    return result
