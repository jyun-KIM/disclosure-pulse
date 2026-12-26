"""Postgres raw를 BigQuery raw로 옮긴다. 몇 번을 다시 실행해도 결과가 같다.

    .venv-bq/bin/python -m tools.bq_load                    # 로컬이 주인인 테이블(Jev 응답)만
    .venv-bq/bin/python -m tools.bq_load --overwrite-cloud  # 시세·공시·배치 기록까지 Postgres의 내용으로 덮어쓴다
    .venv-bq/bin/python -m tools.bq_load --overwrite-cloud --full   # 달라진 날짜만이 아니라 전부 다시
    .venv-bq/bin/python -m tools.bq_load --check            # 옮기지 않고 비교만

BigQuery의 시세·공시·배치 기록은 매일 도는 Cloud Run 배치가 주인이다(ingestion/bq_store.py의 owner).
여기서 옮기면 클라우드가 받은 날짜가 Postgres의 내용으로 바뀌므로, 따로 말하지 않으면 건드리지 않는다.
처음 만들 때와 클라우드 데이터를 버리고 되돌릴 때만 --overwrite-cloud를 쓴다.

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
from typing import Any, Callable

from ingestion.bq_store import LOCATION, PROJECT, TABLES, Table, bq_client

DATASETS = ("raw", "staging", "mart")
# 다른 날짜가 이보다 많으면 날짜별로 나누지 않고 테이블 전체를 한 번에 바꾼다 (날짜 하나 = 적재 작업 하나)
MAX_PARTITION_LOADS = 30
NULL_MARKER = r"\N"  # 빈 문자열과 null을 구분한다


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


def tables_to_sync(check: bool, overwrite_cloud: bool) -> list[Table]:
    """클라우드가 주인인 테이블은 비교하거나, 덮어쓰겠다고 분명히 말했을 때만 다룬다."""
    return [t for t in TABLES if check or overwrite_cloud or t.owner == "local"]


def sync(
    client: Any, conn: Any, full: bool = False, check: bool = False, overwrite_cloud: bool = False,
    log: Callable[[str], None] = print,
) -> bool:
    """옮기고 나서 두 쪽이 같은지 다시 확인한다. 같으면 True."""
    same = True
    tables = tables_to_sync(check, overwrite_cloud)
    skipped = [t.name for t in TABLES if t not in tables]
    if skipped:
        log(f"건너뜀(Cloud Run 배치가 주인): {', '.join(skipped)}")
    if not check:
        ensure_datasets(client)
    with conn.transaction():
        conn.execute("set transaction isolation level repeatable read, read only")
        conn.execute("set local timezone = 'UTC'")
        for table in tables:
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
    parser.add_argument("--overwrite-cloud", action="store_true",
                        help="Cloud Run 배치가 주인인 테이블까지 Postgres의 내용으로 덮어쓴다")
    parser.add_argument("--check", action="store_true", help="옮기지 않고 비교만 한다")
    args = parser.parse_args()
    with pg_connect() as conn:
        if not sync(bq_client(), conn, full=args.full, check=args.check, overwrite_cloud=args.overwrite_cloud):
            raise SystemExit("Postgres와 BigQuery가 다릅니다")


if __name__ == "__main__":
    main()
