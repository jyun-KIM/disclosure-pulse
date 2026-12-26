"""Jev 호출과 저장. 진짜 API는 부르지 않는다: 응답은 공식 문서의 형식을 따라 손으로 만든 가짜다."""

import json

import pytest
import requests

from ingestion import classify as classify_mod
from ingestion.classify import classify, load_config, load_types
from ingestion.sources.jev import JevError, ask, build_request, request_hash

KEY = "test-secret-key"
CFG = {**load_config(), "max_requests_per_second": 1e6, "backoff_seconds": 0}
TYPES = [("소송", "소송 제기"), ("실적", "매출·이익")]


def answer(request, choice="소송", top=0.8, tokens=1000):
    options = list(request["questions"]["disclosure_type"]["criteria"])
    rest = (1 - top) / (len(options) - 1)
    return {
        "model": "jev-1.16.0",
        "answers": {"disclosure_type": {"type": "choice", "choice": choice, "confidence": 0.7,
                                        "probabilities": {o: top if o == choice else rest for o in options}}},
        "usage": {"input_tokens": tokens, "output_tokens": 12},
    }


class FakeResponse:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}
        self.text = body if isinstance(body, str) else json.dumps(body, ensure_ascii=False)

    def json(self):
        if isinstance(self._body, str):
            raise ValueError("not json")
        return self._body


class FakeSession:
    """script의 항목을 차례로 돌려준다. 다 쓰면 정상 응답."""

    def __init__(self, *script):
        self.script, self.sent = list(script), []

    def post(self, url, json, headers, timeout):
        self.sent.append(json)
        step = self.script.pop(0) if self.script else None
        if isinstance(step, Exception):
            raise step
        if step is None:
            return FakeResponse(200, answer(json))
        return step(json) if callable(step) else step


class FakeConn:
    """raw.jev_classification만 흉내 낸다."""

    def __init__(self):
        self.rows, self.commits, self.result = [], 0, []

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        if sql.startswith("insert"):
            keys = ("name", "hash", "order", "status", "request", "response", "http", "error", "latency")
            self.rows.append(dict(zip(keys, params)))
        elif "input_tokens" in sql:
            self.result = [(sum(json.loads(r["response"])["usage"]["input_tokens"] for r in self.rows if r["response"]),)]
        else:
            self.result = [(r["name"], r["hash"]) for r in self.rows if r["status"] == "success"]

    def fetchall(self):
        return self.result

    def commit(self):
        self.commits += 1


def run(conn, names, session, order="base", **cfg):
    return classify(conn, names, {**CFG, **cfg}, KEY, order=order, session=session)


# ---- 요청

def test_request_follows_documented_shape():
    body = build_request("감자결정", TYPES, CFG)
    assert (body["model"], body["state"]) == ("jev-1.16.0", "감자결정")
    question = body["questions"]["disclosure_type"]
    assert question["type"] == "choice"
    assert list(question["criteria"]) == ["소송", "실적", "해당 유형 없음"]


def test_order_changes_only_the_order_and_the_hash():
    bodies = [build_request("감자결정", load_types(), CFG, o) for o in ("base", "reversed", "shuffled")]
    options = [list(b["questions"]["disclosure_type"]["criteria"].items()) for b in bodies]
    assert sorted(options[0]) == sorted(options[1]) == sorted(options[2])
    assert options[0] == options[1][::-1] != options[2]
    assert len({request_hash(b) for b in bodies}) == 3
    assert request_hash(bodies[2]) == request_hash(build_request("감자결정", load_types(), CFG, "shuffled"))


def test_all_types_fit_in_one_question():
    assert 2 <= len(load_types()) + 1 <= 255  # 문서의 선택지 한도


# ---- 응답·재시도

@pytest.mark.parametrize("status", [429, 529])
def test_retries_only_what_docs_call_temporary(status):
    waits = []
    session = FakeSession(FakeResponse(status, "busy", {"retry-after": "3"}), FakeResponse(status, "busy"))
    ask(build_request("a", TYPES, CFG), {**CFG, "backoff_seconds": 2}, KEY, session, sleep=waits.append)
    assert waits == [3.0, 4.0] and len(session.sent) == 3  # 서버가 알려 준 시간, 없으면 2초·4초로 늘림


@pytest.mark.parametrize("status", [400, 401, 413, 422])
def test_bad_request_is_not_retried(status):
    session = FakeSession(FakeResponse(status, {"detail": f"bad {KEY}"}))
    with pytest.raises(JevError) as e:
        ask(build_request("a", TYPES, CFG), CFG, KEY, session)
    assert len(session.sent) == 1 and e.value.http_status == status and KEY not in str(e.value)


def test_network_error_gives_up_without_leaking_key():
    session = FakeSession(*[requests.ConnectionError(f"boom {KEY}")] * 4)
    with pytest.raises(JevError) as e:
        ask(build_request("a", TYPES, CFG), CFG, KEY, session, sleep=lambda s: None)
    assert len(session.sent) == 4 and KEY not in str(e.value)


@pytest.mark.parametrize("break_it", [
    lambda b: b.pop("usage"),
    lambda b: b["answers"]["disclosure_type"].update(choice="없는 유형"),
    lambda b: b["answers"]["disclosure_type"]["probabilities"].pop("실적"),
    lambda b: b["answers"]["disclosure_type"].update(choice="실적"),  # 확률이 가장 높은 것과 다름
])
def test_unexpected_answer_is_rejected_but_kept(break_it):
    def respond(request):
        body = answer(request)
        break_it(body)
        return FakeResponse(200, body)

    with pytest.raises(JevError) as e:
        ask(build_request("a", TYPES, CFG), CFG, KEY, FakeSession(respond))
    assert e.value.response is not None


# ---- 저장·중단

def test_same_name_is_asked_once():
    conn, session = FakeConn(), FakeSession()
    assert run(conn, ["가", "나"], session).asked == 2
    again = run(conn, ["가", "나", "다"], session)
    assert (again.asked, again.skipped, len(session.sent)) == (1, 2, 3)
    assert run(conn, ["가"], session, order="reversed").asked == 1  # 순서 실험은 다른 질문이다
    assert run(conn, ["가"], session, model="jev-9").asked == 1     # 모델이 바뀌면 다시 묻는다
    assert conn.commits == len(conn.rows) == 5                      # 받을 때마다 저장
    assert KEY not in json.dumps(conn.rows, ensure_ascii=False)


def test_failure_is_recorded_and_asked_again_next_time():
    conn, session = FakeConn(), FakeSession(FakeResponse(422, "bad"))
    first = run(conn, ["가", "나"], session)
    assert (first.asked, first.failed, first.stopped) == (1, 1, "")
    assert (conn.rows[0]["status"], conn.rows[0]["http"]) == ("failed", 422)
    assert run(conn, ["가", "나"], session).asked == 1


def test_stops_on_auth_error_and_on_repeated_failures():
    out = run(FakeConn(), ["가", "나", "다"], FakeSession(FakeResponse(401, "no")))
    assert (out.failed, out.left, out.stopped) == (1, 2, "인증 실패")
    out = run(FakeConn(), list("가나다라마"), FakeSession(*[FakeResponse(400, "no")] * 5))
    assert (out.failed, out.left) == (3, 2) and "연달아" in out.stopped


def test_budget_counts_earlier_runs():
    conn, session = FakeConn(), FakeSession()
    limits = {"usd_per_million_input_tokens": 1000, "max_total_usd": 2.5}  # 한 번에 $1
    out = run(conn, list("가나다라마"), session, **limits)
    assert (out.asked, out.left) == (3, 2) and "비용" in out.stopped
    assert run(conn, list("가나다라마"), session, **limits).asked == 0


def test_missing_key_never_calls():
    session = FakeSession()
    with pytest.raises(JevError):
        classify_mod.classify(FakeConn(), ["가"], CFG, "", session=session)
    assert session.sent == []
