"""응답 해석·페이지 처리·인증키 마스킹 테스트. 실제 시세 데이터 대신 가짜 값을 쓴다 (재배포 금지)."""
import datetime as dt

import pytest
import requests

from ingestion.sources.data_go_kr import DataGoKrError, fetch_daily_prices, parse_response

KEY = "secret-service-key-123"
CFG = {
    "url": "https://example.invalid/getStockPriceInfo_V2",
    "service_key_env": "DATA_GO_KR_SERVICE_KEY",
    "market": "KOSPI",
    "page_size": 2,
    "max_requests_per_second": 1000,
    "timeout_seconds": 1,
    "http_retries": 0,
}


def ok(total, items):
    return {"response": {"header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
                         "body": {"totalCount": total, "items": items}}}


def rec(code):
    return {"basDt": "20990101", "srtnCd": code, "clpr": "1"}


def test_parse_list():
    assert parse_response(ok(2, {"item": [rec("A"), rec("B")]})) == (2, [rec("A"), rec("B")])


def test_parse_single_item_object():
    assert parse_response(ok(1, {"item": rec("A")})) == (1, [rec("A")])


def test_parse_empty_items_string():
    assert parse_response(ok(0, "")) == (0, [])


def test_gateway_error():
    body = {"OpenAPI_ServiceResponse": {"cmmMsgHeader": {
        "errMsg": "SERVICE_KEY_IS_NOT_REGISTERED_ERROR", "returnAuthMsg": "등록되지 않은 서비스키", "returnReasonCode": "30"}}}
    with pytest.raises(DataGoKrError, match="SERVICE_KEY_IS_NOT_REGISTERED_ERROR") as exc:
        parse_response(body)
    assert exc.value.retryable is False


def test_result_code_error():
    body = {"response": {"header": {"resultCode": "99", "resultMsg": "UNKNOWN"}, "body": {}}}
    with pytest.raises(DataGoKrError, match="99"):
        parse_response(body)


class FakeResponse:
    def __init__(self, body):
        self._body, self.status_code, self.text = body, 200, ""

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, pages):
        self.pages, self.calls = pages, []

    def get(self, url, params, timeout):
        self.calls.append(params)
        return FakeResponse(self.pages[params["pageNo"] - 1])


def test_fetch_paginates_and_hides_key_from_request_params():
    session = FakeSession([ok(3, {"item": [rec("A"), rec("B")]}), ok(3, {"item": rec("C")})])
    result = fetch_daily_prices(dt.date(2099, 1, 1), CFG, KEY, session=session)
    assert result.total_count == 3 and result.pages == 2
    assert [p["srtnCd"] for p, _ in result.records] == ["A", "B", "C"]
    assert [params["pageNo"] for _, params in result.records] == [1, 1, 2]
    assert all("serviceKey" not in params for _, params in result.records)
    assert session.calls[0]["basDt"] == "20990101" and session.calls[0]["mrktCls"] == "KOSPI"


def test_request_error_message_masks_key():
    class Boom:
        def get(self, url, params, timeout):
            raise requests.ConnectionError(f"failed: {url}?serviceKey={params['serviceKey']}")

    with pytest.raises(DataGoKrError) as e:
        fetch_daily_prices(dt.date(2099, 1, 1), CFG, KEY, session=Boom())
    assert KEY not in str(e.value) and "***" in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__


def test_missing_key():
    with pytest.raises(DataGoKrError, match="DATA_GO_KR_SERVICE_KEY") as exc:
        fetch_daily_prices(dt.date(2099, 1, 1), CFG, "")
    assert exc.value.retryable is False
