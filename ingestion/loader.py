"""raw 적재. DB-API 연결(psycopg2/psycopg3)을 받아 쓴다.

흐름: start_batch(running, 커밋) → 수집 → complete_batch(행 적재 + success, 한 트랜잭션)
                                         └ 실패 시 fail_batch(failed, 커밋)
raw 행과 배치 성공 기록이 같은 트랜잭션이므로 "success인데 행이 일부만 있는" 상태는 생기지 않는다.
"""
from __future__ import annotations

import datetime as dt
import json
from typing import Any, Iterable

from ingestion.config import DDL_DIR

# source 이름 → raw 테이블. SQL 문자열에 들어가므로 화이트리스트로만 고른다.
RAW_TABLES = {
    "daily_price": "raw.daily_price",
    "dart_disclosure": "raw.dart_disclosure",
}


def apply_ddl(conn) -> list[str]:
    """ingestion/ddl/*.sql을 이름 순으로 실행 (create ... if not exists라 반복 실행 안전)."""
    applied = []
    with conn.cursor() as cur:
        for path in sorted(DDL_DIR.glob("*.sql")):
            cur.execute(path.read_text(encoding="utf-8"))
            applied.append(path.name)
    conn.commit()
    return applied


def start_batch(conn, batch_id: str, source: str, target_date: dt.date) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "insert into raw.ingestion_batch (batch_id, source, target_date, status) values (%s, %s, %s, 'running')",
            (batch_id, source, target_date),
        )
    conn.commit()


def complete_batch(
    conn,
    batch_id: str,
    source: str,
    target_date: dt.date,
    records: Iterable[tuple[dict[str, Any], dict[str, Any]]],
    api_total_count: int,
) -> int:
    table = RAW_TABLES[source]
    rows = [
        (batch_id, target_date, json.dumps(payload, ensure_ascii=False), json.dumps(params, ensure_ascii=False))
        for payload, params in records
    ]
    try:
        with conn.cursor() as cur:
            if rows:
                cur.executemany(
                    f"insert into {table} (batch_id, target_date, payload, request_params) "
                    "values (%s, %s, %s::jsonb, %s::jsonb)",
                    rows,
                )
            cur.execute(
                "update raw.ingestion_batch set status = 'success', api_total_count = %s, loaded_count = %s, "
                "finished_at = now() where batch_id = %s",
                (api_total_count, len(rows), batch_id),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)


def fail_batch(conn, batch_id: str, error: str, api_total_count: int | None = None) -> None:
    conn.rollback()  # 진행 중이던 트랜잭션이 있으면 정리
    with conn.cursor() as cur:
        cur.execute(
            "update raw.ingestion_batch set status = 'failed', api_total_count = %s, loaded_count = 0, "
            "finished_at = now(), error_message = %s where batch_id = %s",
            (api_total_count, error[:2000], batch_id),
        )
    conn.commit()
