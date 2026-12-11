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


def apply_ddl(conn, lock_timeout_seconds: int = 60) -> list[str]:
    """DDL 파일을 하나씩 커밋해 잠금 보유 시간을 줄인다.

    모든 DDL을 한 트랜잭션으로 묶으면 이미 처리한 테이블의 잠금을 쥔 채 다음
    테이블을 기다릴 수 있다. DDL은 모두 ``IF NOT EXISTS``라 부분 적용 후
    다음 실행에서 이어서 처리해도 안전하다.
    """
    applied = []
    for path in sorted(DDL_DIR.glob("*.sql")):
        try:
            with conn.cursor() as cur:
                # set_config(..., true)는 SET LOCAL과 같고, psycopg2/3 모두
                # 파라미터 바인딩을 지원한다. 트랜잭션 commit 뒤 자동으로 해제된다.
                cur.execute(
                    "select set_config('lock_timeout', %s, true)",
                    (f"{int(lock_timeout_seconds)}s",),
                )
                cur.execute(path.read_text(encoding="utf-8"))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        applied.append(path.name)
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
