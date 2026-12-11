"""DART 목록 응답 해석·페이지 처리·인증키 마스킹 테스트 (가짜 레코드 사용)."""
import datetime as dt

import pytest
import requests

from ingestion.sources.dart import DartError, fetch_disclosures, parse_response

KEY = "dart-secret-key-0123456789"
CFG = {
    "url": "https://example.invalid/list.json",
    "api_key_env": "DART_API_KEY",
    "corp_cls": "Y",
    "last_reprt_at": "N",
    "page_size": 2,
    "max_requests_per_second": 1000,
    "timeout_seconds": 1,
    "http_retries": 0,
}


def ok(total, total_page, items):
    return {"status": "000", "message": "정상", "total_count": total, "total_page": total_page, "list": items}


def rec(no, name="주요사항보고서(유상증자결정)"):
    return {"rcept_no": no, "corp_name": "가나다", "stock_code": "000000", "report_nm": name, "rm": ""}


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
        return FakeResponse(self.pages[params["page_no"] - 1])


def test_parse_ok():
    assert parse_response(ok(2, 1, [rec("1"), rec("2")])) == (2, 1, [rec("1"), rec("2")])


def test_parse_no_data_is_zero_rows_not_error():
    assert parse_response({"status": "013", "message": "조회된 데이타가 없습니다."}) == (0, 0, [])


@pytest.mark.parametrize("status", ["010", "020", "800"])
def test_parse_error_status(status):
    with pytest.raises(DartError, match=status):
        parse_response({"status": status, "message": "x"})


def test_permanent_status_is_not_retryable_but_maintenance_is():
    with pytest.raises(DartError) as permanent:
        parse_response({"status": "020", "message": "일일 요청 제한 초과"})
    with pytest.raises(DartError) as temporary:
        parse_response({"status": "800", "message": "점검"})
    assert permanent.value.retryable is False
    assert temporary.value.retryable is True


def test_fetch_paginates_with_fixed_params_and_hides_key():
    session = FakeSession([ok(3, 2, [rec("1"), rec("2")]), ok(3, 2, [rec("3")])])
    result = fetch_disclosures(dt.date(2099, 1, 1), CFG, KEY, session=session)
    assert result.total_count == 3 and result.pages == 2
    assert [r["rcept_no"] for r, _ in result.records] == ["1", "2", "3"]
    assert all("crtfc_key" not in params for _, params in result.records)
    first = session.calls[0]
    assert (first["bgn_de"], first["end_de"], first["corp_cls"], first["last_reprt_at"]) == ("20990101", "20990101", "Y", "N")
    assert first["crtfc_key"] == KEY


def test_page_boundary_duplicate_is_rejected():
    # 정렬이 흔들려 2번이 두 페이지에 나오고 3번이 빠진 상황: 건수는 3으로 같아 보인다
    session = FakeSession([ok(3, 2, [rec("1"), rec("2")]), ok(3, 2, [rec("2")])])
    with pytest.raises(DartError, match="중복 1건"):
        fetch_disclosures(dt.date(2099, 1, 1), CFG, KEY, session=session)


def test_request_error_message_masks_key():
    class Boom:
        def get(self, url, params, timeout):
            raise requests.ConnectionError(f"failed: {url}?crtfc_key={params['crtfc_key']}")

    with pytest.raises(DartError) as e:
        fetch_disclosures(dt.date(2099, 1, 1), CFG, KEY, session=Boom())
    assert KEY not in str(e.value) and "***" in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__


def test_missing_key():
    with pytest.raises(DartError, match="DART_API_KEY") as exc:
        fetch_disclosures(dt.date(2099, 1, 1), CFG, "")
    assert exc.value.retryable is False
