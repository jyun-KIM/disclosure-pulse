"""프로듀서·컨슈머·도구·Airflow가 함께 쓰는 것: 설정 파일 위치, DB 접속, 테이블 정의 적용."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg

BASE_DIR = Path(__file__).resolve().parent
PRODUCER_CONFIG = BASE_DIR / "config" / "upbit.yaml"
CONSUMER_CONFIG = BASE_DIR / "config" / "consumer.yaml"
MONITOR_CONFIG = BASE_DIR / "config" / "monitor.yaml"
DDL_DIR = BASE_DIR / "ddl"
DDL_LOCK_KEY = 7_290_001  # 여러 프로그램이 동시에 시작해도 DDL은 하나씩 (값 자체는 의미 없음)


def warehouse_connect(application_name: str = "upbit-tools") -> psycopg.Connection:
    env = os.environ
    return psycopg.connect(
        host=env["WAREHOUSE_DB_HOST"], port=env["WAREHOUSE_DB_PORT"], dbname=env["WAREHOUSE_DB_NAME"],
        user=env["WAREHOUSE_DB_USER"], password=env["WAREHOUSE_DB_PASSWORD"],
        connect_timeout=10, application_name=application_name, autocommit=True,  # 트랜잭션은 코드에서 명시
    )


def apply_ddl(conn: psycopg.Connection, pattern: str = "*.sql") -> None:
    for path in sorted(DDL_DIR.glob(pattern)):
        with conn.transaction():  # 파일마다 커밋: 여러 테이블 잠금을 한꺼번에 쥐지 않는다
            conn.execute("select set_config('lock_timeout', '60s', true)")
            conn.execute("select pg_advisory_xact_lock(%s)", (DDL_LOCK_KEY,))
            conn.execute(path.read_text(encoding="utf-8"))
