"""Postgres raw를 BigQuery raw로 옮긴다. 몇 번을 다시 실행해도 결과가 같다.

    .venv-bq/bin/python -m tools.bq_load              # 달라진 날짜만
    .venv-bq/bin/python -m tools.bq_load --full       # 전부 다시
    .venv-bq/bin/python -m tools.bq_load --check      # 옮기지 않고 비교만

다시 실행해도 같은 이유
  - 행을 덧붙이지 않고 **통째로 바꾼다**(WRITE_TRUNCATE). 큰 테이블은 날짜 파티션 하나씩, 작은 테이블은 전체를.
  - 적재 작업(load job)은 전부 성공하거나 전혀 반영되지 않는다. 중간에 끊겨도 반만 들어간 날짜는 생기지 않는다.
  - 어느 날짜가 다른지는 날짜별 (건수, 마지막 수집 시각)으로 안다. raw는 지우지 않고 쌓기만 하므로 이 둘이 같으면 같은 데이터다.

읽는 순서
  - Postgres는 한 트랜잭션(repeatable read)으로 읽는다. 옮기는 동안 일 배치가 돌아도 네 테이블의 시점이 같다.
  - ingestion_batch는 **마지막에** 옮긴다. 먼저 옮기면 "성공한 배치"가 있는데 그 행이 없는 순간이 생기고,
    그때 dbt가 돌면 그 날짜가 통째로 빈다.

비용: 적재 작업은 무료다. 비교 쿼리는 작은 칼럼 두 개만 읽고, 쿼리마다 읽는 상한(MAX_BYTES_BILLED)이 있다.
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import os
import tempfile
from dataclasses import dataclass
from typing import Any, Callable

PROJECT = os.environ.get("BQ_PROJECT", "disclosure-pulse")
LOCATION = "asia-northeast3"  # 서울. 데이터셋을 만든 뒤에는 바꿀 수 없다
DATASETS = ("raw", "staging", "mart")
MAX_BYTES_BILLED = 1024**3  # 쿼리 하나가 1GiB 넘게 읽으려 하면 실행되지 않고 실패한다
# 다른 날짜가 이보다 많으면 날짜별로 나누지 않고 테이블 전체를 한 번에 바꾼다 (날짜 하나 = 적재 작업 하나)
MAX_PARTITION_LOADS = 30
NULL_MARKER = r"\N"  # 빈 문자열과 null을 구분한다


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[tuple[str, str], ...]  # (이름, BigQuery 타입). Postgres 칼럼 이름과 같다
    partition: str | None = None

    @property
    def id(self) -> str:
        return f"{PROJECT}.raw.{self.name}"


# 순서가 곧 옮기는 순서다. ingestion_batch가 마지막이어야 한다.
TABLES = (
    Table("daily_price", (
        ("batch_id", "STRING"), ("target_date", "DATE"), ("payload", "JSON"), ("request_params", "JSON"),
        ("ingested_at", "TIMESTAMP"), ("srtn_cd", "STRING"), ("bas_dt", "STRING"),
    ), partition="target_date"),
    Table("dart_disclosure", (
        ("batch_id", "STRING"), ("target_date", "DATE"), ("payload", "JSON"), ("request_params", "JSON"),
        ("ingested_at", "TIMESTAMP"), ("rcept_no", "STRING"),
    ), partition="target_date"),
    Table("jev_classification", (
        ("call_id", "INT64"), ("report_base_nm", "STRING"), ("request_hash", "STRING"), ("option_order", "STRING"),
        # 보낸 내용은 글자 그대로 남겨야 해서(선택지 순서) JSON이 아니라 STRING. JSON 타입은 키 순서를 보장하지 않는다
        ("status", "STRING"), ("request", "STRING"), ("response", "JSON"), ("http_status", "INT64"),
        ("error_message", "STRING"), ("latency_ms", "INT64"), ("called_at", "TIMESTAMP"),
    )),
    Table("ingestion_batch", (
        ("batch_id", "STRING"), ("source", "STRING"), ("target_date", "DATE"), ("status", "STRING"),
        ("api_total_count", "INT64"), ("loaded_count", "INT64"), ("started_at", "TIMESTAMP"),
        ("finished_at", "TIMESTAMP"), ("error_message", "STRING"),
    )),
)

Fingerprint = dict[dt.date, tuple[int, dt.datetime]]


def changed_dates(source: Fingerprint, target: Fingerprint) -> list[dt.date]:
    """다시 옮길 날짜. 한쪽에만 있는 날짜도 포함한다 (Postgres에 없으면 BigQuery에서도 비워야 같아진다)."""
    return sorted(d for d in source.keys() | target.keys() if source.get(d) != target.get(d))


def load_plan(changed: list[dt.date], full: bool, max_partitions: int = MAX_PARTITION_LOADS) -> list[dt.date] | None:
    """날짜별로 바꿀 목록. None이면 테이블 전체를 바꾼다."""
    if full or len(changed) > max_partitions:
        return None
    return changed


def copy_sql(table: Table, day: dt.date | None) -> str:
    """Postgres에서 CSV로 꺼내는 문장. 날짜는 date 객체만 받으므로 SQL에 그대로 넣어도 안전하다."""
    where = f" where {table.partition} = date '{day.isoformat()}'" if day else ""
    columns = ", ".join(name for name, _ in table.columns)
    return f"copy (select {columns} from raw.{table.name}{where}) to stdout with (format csv, null '{NULL_MARKER}')"


FINGERPRINT_SQL = "select target_date, count(*), max(ingested_at) from {table} group by target_date"


def pg_fingerprint(conn: Any, table: Table) -> Fingerprint:
    rows = conn.execute(FINGERPRINT_SQL.format(table=f"raw.{table.name}")).fetchall()
    return {d: (n, at) for d, n, at in rows}


def bq_fingerprint(client: Any, table: Table) -> Fingerprint:
    return {d: (n, at) for d, n, at in client.query_and_wait(FINGERPRINT_SQL.format(table=f"`{table.id}`"))}


def ensure_datasets(client: Any) -> None:
    from google.cloud import bigquery

    for name in DATASETS:
        dataset = bigquery.Dataset(f"{PROJECT}.{name}")
        dataset.location = LOCATION
        found = client.create_dataset(dataset, exists_ok=True)
        # 다른 위치에 이미 있으면 조인이 안 된다. 조용히 넘어가지 않고 멈춘다
        if client.get_dataset(found.reference).location != LOCATION:
            raise RuntimeError(f"{name} 데이터셋의 위치가 {LOCATION}이 아닙니다")


def ensure_table(client: Any, table: Table) -> None:
    from google.cloud import bigquery

    target = bigquery.Table(table.id, schema=[bigquery.SchemaField(n, t) for n, t in table.columns])
    if table.partition:
        target.time_partitioning = bigquery.TimePartitioning(field=table.partition)
    client.create_table(target, exists_ok=True)


def replace(client: Any, conn: Any, table: Table, day: dt.date | None) -> int:
    """테이블 전체(day=None) 또는 날짜 파티션 하나를 Postgres의 내용으로 바꾼다. 바꾼 뒤의 행 수를 돌려준다."""
    from google.cloud import bigquery

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        schema=[bigquery.SchemaField(n, t) for n, t in table.columns],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        null_marker=NULL_MARKER,
        allow_quoted_newlines=True,
    )
    if table.partition:
        config.time_partitioning = bigquery.TimePartitioning(field=table.partition)
    with tempfile.TemporaryFile() as f:
        # 압축해서 올린다: 가장 오래 걸리는 것이 노트북에서 올리는 시간이다. BigQuery가 gzip CSV를 그대로 읽는다
        with gzip.GzipFile(fileobj=f, mode="wb", compresslevel=1) as z:
            with conn.cursor() as cur, cur.copy(copy_sql(table, day)) as copy:
                for chunk in copy:
                    z.write(chunk)
        f.seek(0)
        target = f"{table.id}${day:%Y%m%d}" if day else table.id
        job = client.load_table_from_file(f, target, job_config=config, location=LOCATION)
        job.result()
    return job.output_rows


def sync(client: Any, conn: Any, full: bool = False, check: bool = False, log: Callable[[str], None] = print) -> bool:
    """옮기고 나서 두 쪽이 같은지 다시 확인한다. 같으면 True."""
    same = True
    if not check:
        ensure_datasets(client)
    with conn.transaction():
        conn.execute("set transaction isolation level repeatable read, read only")
        conn.execute("set local timezone = 'UTC'")
        for table in TABLES:
            if not check:
                ensure_table(client, table)
            expected = conn.execute(f"select count(*) from raw.{table.name}").fetchone()[0]
            if table.partition:
                source = pg_fingerprint(conn, table)
                changed = changed_dates(source, bq_fingerprint(client, table))
                if check:
                    log(f"{table.name}: Postgres {expected:,}행, 다른 날짜 {len(changed)}일 {[str(d) for d in changed[:5]]}")
                    same = same and not changed
                    continue
                days = load_plan(changed, full)
                if days is None:
                    replace(client, conn, table, None)
                else:
                    for day in days:
                        replace(client, conn, table, day)
                left = changed_dates(source, bq_fingerprint(client, table))
                how = "전체 교체" if days is None else f"날짜 {len(days)}일 교체"
            else:
                left = []
                if not check:
                    replace(client, conn, table, None)
                how = "비교만" if check else "전체 교체"
            actual = client.get_table(table.id).num_rows
            ok = actual == expected and not left
            same = same and ok
            log(f"{table.name}: {how}, Postgres {expected:,}행 / BigQuery {actual:,}행, {'일치' if ok else f'불일치 {left[:5]}'}")
    return same


def bq_client() -> Any:
    from google.cloud import bigquery

    return bigquery.Client(
        project=PROJECT, location=LOCATION,
        default_query_job_config=bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED),
    )


def pg_connect() -> Any:
    import psycopg

    env = os.environ
    return psycopg.connect(
        host=env.get("WAREHOUSE_DB_HOST", "localhost"), port=env.get("WAREHOUSE_DB_PORT", "5433"),
        dbname=env["WAREHOUSE_DB_NAME"], user=env["WAREHOUSE_DB_USER"], password=env["WAREHOUSE_DB_PASSWORD"],
        connect_timeout=10, application_name="bq-load", autocommit=True,  # 트랜잭션은 코드에서 명시
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Postgres raw → BigQuery raw")
    parser.add_argument("--full", action="store_true", help="달라진 날짜만이 아니라 전부 다시 옮긴다")
    parser.add_argument("--check", action="store_true", help="옮기지 않고 비교만 한다")
    args = parser.parse_args()
    with pg_connect() as conn:
        if not sync(bq_client(), conn, full=args.full, check=args.check):
            raise SystemExit("Postgres와 BigQuery가 다릅니다")


if __name__ == "__main__":
    main()
