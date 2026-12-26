"""BigQuery raw 저장소: 테이블 정의와 수집 배치 적재. ingestion.loader(Postgres)와 같은 세 함수를 제공한다.

    run_collection(store.client, ..., store=store)   # 수집 판정 규칙(ingestion/collect.py)은 두 저장소가 함께 쓴다

Postgres와 다른 점
  - Postgres는 행과 "성공" 기록을 한 트랜잭션에 넣는다. 여기서는 **행 먼저, 성공 기록은 마지막**에 넣는다.
    적재 작업(load job) 하나는 전부 들어가거나 전혀 안 들어간다. 사이에 죽으면 성공 기록이 없는 행만 남고,
    staging은 성공한 배치의 행만 고르므로 결과에 영향이 없다. "성공인데 일부만 있는" 상태는 생기지 않는다.
  - 'running' 행을 먼저 넣고 나중에 고치지 않는다. 끝났을 때 한 번만 넣는다. 수정(update)은 요금이 들고
    두 소스가 동시에 고치면 충돌한다. 적재 작업은 무료다. 도중에 죽은 실행은 Cloud Run 실행 기록에 남는다.
  - 생성 칼럼이 없어 키(srtn_cd 등)를 여기서 payload에서 꺼내 넣는다.
"""
from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

PROJECT = os.environ.get("BQ_PROJECT", "disclosure-pulse")
LOCATION = "asia-northeast3"  # 서울. 데이터셋을 만든 뒤에는 바꿀 수 없다
MAX_BYTES_BILLED = 1024**3  # 쿼리 하나가 1GiB 넘게 읽으려 하면 실행되지 않고 실패한다


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[tuple[str, str], ...]  # (이름, BigQuery 타입). Postgres 칼럼 이름과 같다
    partition: str | None = None
    # 이 테이블에 쓰는 곳은 하나뿐이다. "cloud" = Cloud Run 배치, "local" = 노트북의 tools/bq_load.py
    owner: str = "cloud"
    # payload에서 꺼내는 칼럼: 칼럼 이름 → payload의 키 (Postgres DDL의 생성 칼럼과 같다)
    from_payload: dict[str, str] = field(default_factory=dict, hash=False)

    @property
    def id(self) -> str:
        return f"{PROJECT}.raw.{self.name}"


# 순서가 곧 옮기는 순서다. ingestion_batch가 마지막이어야 한다.
TABLES = (
    Table("daily_price", (
        ("batch_id", "STRING"), ("target_date", "DATE"), ("payload", "JSON"), ("request_params", "JSON"),
        ("ingested_at", "TIMESTAMP"), ("srtn_cd", "STRING"), ("bas_dt", "STRING"),
    ), partition="target_date", from_payload={"srtn_cd": "srtnCd", "bas_dt": "basDt"}),
    Table("dart_disclosure", (
        ("batch_id", "STRING"), ("target_date", "DATE"), ("payload", "JSON"), ("request_params", "JSON"),
        ("ingested_at", "TIMESTAMP"), ("rcept_no", "STRING"),
    ), partition="target_date", from_payload={"rcept_no": "rcept_no"}),
    Table("jev_classification", (
        ("call_id", "INT64"), ("report_base_nm", "STRING"), ("request_hash", "STRING"), ("option_order", "STRING"),
        # 보낸 내용은 글자 그대로 남겨야 해서(선택지 순서) JSON이 아니라 STRING. JSON 타입은 키 순서를 보장하지 않는다
        ("status", "STRING"), ("request", "STRING"), ("response", "JSON"), ("http_status", "INT64"),
        ("error_message", "STRING"), ("latency_ms", "INT64"), ("called_at", "TIMESTAMP"),
    ), owner="local"),
    Table("ingestion_batch", (
        ("batch_id", "STRING"), ("source", "STRING"), ("target_date", "DATE"), ("status", "STRING"),
        ("api_total_count", "INT64"), ("loaded_count", "INT64"), ("started_at", "TIMESTAMP"),
        ("finished_at", "TIMESTAMP"), ("error_message", "STRING"),
    )),
)
BY_NAME = {t.name: t for t in TABLES}
SOURCE_TABLES = {"daily_price": BY_NAME["daily_price"], "dart_disclosure": BY_NAME["dart_disclosure"]}


def bq_client() -> Any:
    from google.cloud import bigquery

    return bigquery.Client(
        project=PROJECT, location=LOCATION,
        default_query_job_config=bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED),
    )


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


class BigQueryStore:
    """소스 하나가 하나씩 쓴다. 한 번에 배치 하나만 진행한다."""

    def __init__(self, client: Any, now: Callable[[], dt.datetime] = _utcnow):
        self.client = client
        self._now = now
        self._open: dict[str, tuple[str, dt.date, dt.datetime]] = {}

    def _append(self, table: Table, rows: list[dict[str, Any]]) -> None:
        from google.cloud import bigquery

        config = bigquery.LoadJobConfig(
            schema=[bigquery.SchemaField(n, t) for n, t in table.columns],
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        )
        self.client.load_table_from_json(rows, table.id, job_config=config, location=LOCATION).result()

    def _record(self, batch_id: str, status: str, total: int | None, loaded: int, error: str | None) -> None:
        source, target_date, started_at = self._open[batch_id]
        self._append(BY_NAME["ingestion_batch"], [{
            "batch_id": batch_id, "source": source, "target_date": target_date.isoformat(), "status": status,
            "api_total_count": total, "loaded_count": loaded, "started_at": started_at.isoformat(),
            "finished_at": self._now().isoformat(), "error_message": error,
        }])
        del self._open[batch_id]

    def start_batch(self, conn: Any, batch_id: str, source: str, target_date: dt.date) -> None:
        self._open[batch_id] = (source, target_date, self._now())

    def complete_batch(
        self, conn: Any, batch_id: str, source: str, target_date: dt.date,
        records: Iterable[tuple[dict[str, Any], dict[str, Any]]], api_total_count: int,
    ) -> int:
        table = SOURCE_TABLES[source]
        at = self._now().isoformat()
        rows = [
            {
                "batch_id": batch_id, "target_date": target_date.isoformat(), "payload": payload,
                "request_params": params, "ingested_at": at,
                **{column: payload.get(key) for column, key in table.from_payload.items()},
            }
            for payload, params in records
        ]
        if rows:
            self._append(table, rows)
        self._record(batch_id, "success", api_total_count, len(rows), None)
        return len(rows)

    def fail_batch(self, conn: Any, batch_id: str, error: str, api_total_count: int | None = None) -> None:
        self._record(batch_id, "failed", api_total_count, 0, error[:2000])


def load_succeeded(client: Any, start: dt.date) -> dict[str, set[dt.date]]:
    """ingestion.gaps.load_succeeded의 BigQuery판. 날짜는 date 객체라 SQL에 그대로 넣어도 안전하다."""
    out: dict[str, set[dt.date]] = {}
    for source, day in client.query_and_wait(
        f"select distinct source, target_date from `{BY_NAME['ingestion_batch'].id}` "
        f"where status = 'success' and target_date >= date '{start.isoformat()}'"
    ):
        out.setdefault(source, set()).add(day)
    return out
