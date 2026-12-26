"""이번 달 BigQuery 사용량을 무료 한도와 비교한다. 작업 목록과 테이블 정보만 읽어 비용이 들지 않는다.

    .venv-bq/bin/python -m tools.bq_usage

무료 한도는 결제 계정 단위라 같은 계정의 다른 프로젝트 사용량도 합쳐진다. 여기서는 이 프로젝트의 몫만 보인다.
"""

from __future__ import annotations

import datetime as dt

from tools.bq_load import PROJECT, bq_client

FREE_QUERY_BYTES = 1024**4      # 월 1TiB
FREE_STORAGE_BYTES = 10 * 1024**3  # 월 10GiB


def main() -> None:
    client = bq_client()
    now = dt.datetime.now(dt.timezone.utc)
    month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    billed = queries = 0
    for job in client.list_jobs(all_users=True, min_creation_time=month):
        if job.job_type == "query":
            billed += job.total_bytes_billed or 0
            queries += 1
    print(f"쿼리 {now:%Y-%m}: {queries:,}개, 과금 대상 {billed / 1024**3:.2f}GiB = 무료 한도의 {billed / FREE_QUERY_BYTES:.2%}")
    stored = 0
    for dataset in client.list_datasets():
        size = sum(client.get_table(t.reference).num_bytes or 0 for t in client.list_tables(dataset.reference))
        stored += size
        print(f"저장 {dataset.dataset_id}: {size / 1024**2:,.1f}MiB")
    print(f"저장 합계: {stored / 1024**3:.3f}GiB = 무료 한도의 {stored / FREE_STORAGE_BYTES:.2%}")


if __name__ == "__main__":
    main()
