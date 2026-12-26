"""룰이 못 붙인 보고서명을 Jev에 묻고 결과를 raw에 남긴다.

- 한 번 물을 때마다 바로 저장한다. 중간에 멈춰도 다음 실행이 남은 이름부터 이어서 한다.
- 같은 이름에 같은 질문(모델·지시문·선택지·순서)을 했고 성공했다면 다시 묻지 않는다.
- 여기서는 유형을 정하지 않는다. 받은 답을 쓸지 검토 큐로 보낼지는 dbt가 정한다 (int_report_classification).
"""

from __future__ import annotations

import csv
import json
import logging
from dataclasses import dataclass
from typing import Any, Iterable

import requests

from ingestion.config import PACKAGE_DIR, load_yaml
from ingestion.sources.base import RateLimiter
from ingestion.sources.jev import JevError, ask, build_request, request_hash

log = logging.getLogger(__name__)

TYPES_CSV = PACKAGE_DIR.parent / "dbt" / "seeds" / "disclosure_types.csv"

# 룰도 사람도 정하지 않은 이름. 공시가 많은 이름부터 (한도에 걸려 멈춰도 효과가 큰 것이 먼저 끝나게)
PENDING_SQL = """
select c.report_base_nm
from mart.int_report_classification c
join mart.int_disclosure_events e using (report_base_nm)
where c.rule_type is null and c.human_type is null
group by 1 order by count(*) desc, 1
"""


@dataclass
class ClassifyResult:
    asked: int = 0
    skipped: int = 0
    failed: int = 0
    left: int = 0          # 한도 때문에 묻지 못한 이름
    input_tokens: int = 0
    stopped: str = ""      # 도중에 멈춘 이유


def load_config() -> dict[str, Any]:
    return load_yaml("jev.yaml")


def load_types() -> list[tuple[str, str]]:
    with open(TYPES_CSV, encoding="utf-8") as f:
        return [(r["disclosure_type"], r["definition"]) for r in csv.DictReader(f)]


def _query(conn, sql: str, params: tuple = ()) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def pending_names(conn) -> list[str]:
    return [name for name, in _query(conn, PENDING_SQL)]


def spent_usd(conn, cfg: dict[str, Any]) -> float:
    (tokens,), = _query(
        conn, "select coalesce(sum((response -> 'usage' ->> 'input_tokens')::bigint), 0) from raw.jev_classification"
    )
    return int(tokens) * float(cfg["usd_per_million_input_tokens"]) / 1e6


def _save(conn, name: str, digest: str, order: str, request: dict, *, response=None, http_status=None,
          error: str | None = None, latency_ms: int | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "insert into raw.jev_classification (report_base_nm, request_hash, option_order, status, request,"
            " response, http_status, error_message, latency_ms) values (%s, %s, %s, %s, %s::json, %s::jsonb, %s, %s, %s)",
            (name, digest, order, "failed" if error else "success", json.dumps(request, ensure_ascii=False),
             None if response is None else json.dumps(response, ensure_ascii=False),
             http_status, error and error[:2000], latency_ms),
        )
    conn.commit()


def classify(
    conn,
    names: Iterable[str],
    cfg: dict[str, Any],
    api_key: str,
    *,
    order: str = "base",
    session: requests.Session | None = None,
) -> ClassifyResult:
    if not api_key:
        raise JevError(f"환경변수 {cfg['api_key_env']}가 비어 있습니다")
    types = load_types()
    done = set(_query(conn, "select report_base_nm, request_hash from raw.jev_classification where status = 'success'"))
    out = ClassifyResult()
    todo = []
    for name in names:
        request = build_request(name, types, cfg, order)
        digest = request_hash(request)
        if (name, digest) in done:
            out.skipped += 1
        else:
            todo.append((name, digest, request))

    session = session or requests.Session()
    limiter = RateLimiter(cfg["max_requests_per_second"])
    price = float(cfg["usd_per_million_input_tokens"]) / 1e6
    already = spent_usd(conn, cfg)
    in_a_row = 0
    for i, (name, digest, request) in enumerate(todo):
        if i >= int(cfg["max_calls_per_run"]):
            out.stopped = f"한 번에 묻는 한도 {cfg['max_calls_per_run']}건"
        elif already + out.input_tokens * price >= float(cfg["max_total_usd"]):
            out.stopped = f"비용 한도 ${cfg['max_total_usd']}"
        elif in_a_row >= int(cfg["stop_after_failures"]):
            out.stopped = f"연달아 {in_a_row}건 실패"
        if out.stopped:
            out.left = len(todo) - i
            break
        limiter.wait()
        try:
            answer = ask(request, cfg, api_key, session)
        except JevError as e:
            _save(conn, name, digest, order, request, response=e.response, http_status=e.http_status, error=str(e))
            log.warning("Jev 실패 [%s]: %s", name, e)
            out.failed += 1
            in_a_row += 1
            if e.is_auth:  # 키 문제는 다음 이름도 똑같이 실패한다
                out.stopped, out.left = "인증 실패", len(todo) - i - 1
                break
            continue
        _save(conn, name, digest, order, request, response=answer.response, http_status=answer.http_status,
              latency_ms=answer.latency_ms)
        in_a_row = 0
        out.asked += 1
        out.input_tokens += int(answer.response["usage"]["input_tokens"])
    return out
