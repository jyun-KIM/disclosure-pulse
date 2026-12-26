"""클라우드 일 배치: 수집 → BigQuery raw → dbt build → 빈 날 점검 → 생존 신호. Cloud Run Job이 실행한다.

    python -m cloud.daily_batch                            # 예약 실행과 같음 (직전 거래일, 공시는 그 사이 모든 날)
    python -m cloud.daily_batch --target-date 2026-12-23   # 날짜 하나를 다시 받는다
    python -m cloud.daily_batch --skip-collect             # 수집 없이 dbt와 점검만

Airflow DAG(dags/daily_batch.py)와 같은 규칙을 쓴다. 날짜 계산, 수집, 판정, 빈 날 점검은 ingestion/에 있고
여기서는 순서와 재시도만 정한다.
  - 시세와 공시는 동시에, 한 소스 안에서는 날짜를 하나씩 (Airflow pool 1칸과 같다)
  - 재시도 횟수와 간격은 ingestion/config/sources.yaml의 값 그대로
  - 한쪽 수집이 실패해도 dbt와 점검은 실행하고, 전체는 실패(종료 코드 1)로 남긴다
  - 실행일이 휴장이면 할 일 없이 성공으로 끝난다. 이때도 생존 신호는 보낸다 (안 보내면 휴장일마다 거짓 알림이 온다)
  - 날짜를 지정한 실행은 생존 신호를 보내지 않는다. 손으로 돌린 성공이 멈춘 예약을 가리면 안 된다
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import resource
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

from cloud.notify import failure_message, ping, send_slack
from ingestion.bq_store import BigQueryStore, bq_client, load_succeeded
from ingestion.collect import batch_id_for, is_non_retryable_error, run_collection
from ingestion.config import load_yaml, source_config
from ingestion.gaps import check_gaps
from ingestion.krx_calendar import Target, plan_targets
from ingestion.sources.base import FetchResult

log = logging.getLogger("cloud.daily_batch")

KST = ZoneInfo("Asia/Seoul")
DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"
DBT_COMMAND = [
    "dbt", "--no-use-colors", "build", "--target", "bigquery", "--exclude", "tag:streaming",
    "--profiles-dir", ".", "--target-path", "/tmp/dbt/target", "--log-path", "/tmp/dbt/logs",
]

Fetch = Callable[[dt.date], FetchResult]


def fetchers() -> dict[str, Fetch]:
    from ingestion.sources.dart import fetch_disclosures
    from ingestion.sources.data_go_kr import fetch_daily_prices

    price, dart = source_config("daily_price"), source_config("dart_disclosure")
    return {
        "daily_price": lambda d: fetch_daily_prices(d, price, os.environ.get(price["service_key_env"], "").strip()),
        "dart_disclosure": lambda d: fetch_disclosures(d, dart, os.environ.get(dart["api_key_env"], "").strip()),
    }


def plan(run_date: dt.date, target_date: dt.date | None) -> dict[str, list[Target]]:
    """소스별 대상 날짜. 시세는 주말을 빼고, 공시는 사이의 모든 날을 받는다."""
    return {
        "daily_price": plan_targets(run_date, target_date, include_weekends=False),
        "dart_disclosure": plan_targets(run_date, target_date, include_weekends=True),
    }


def collect_source(
    source: str, targets: list[Target], fetch: Fetch, store: Any, run_id: str,
    retries: int, delay_seconds: float, sleep: Callable[[float], None] = time.sleep,
) -> dict[str, str]:
    """한 소스의 날짜들을 받는다. 실패한 날짜만 모아 간격을 두고 다시 받는다. 끝내 실패한 날짜 → 오류를 돌려준다."""
    failed: dict[str, str] = {}
    pending = list(targets)
    for attempt in range(1, retries + 2):
        again = []
        for target in pending:
            batch_id = batch_id_for(source, target.date, run_id, attempt)
            try:
                out = run_collection(
                    store.client, source, batch_id, target.date, target.expected_trading, fetch, store=store)
            except Exception as e:
                error = f"{type(e).__name__}: {e}"
                log.warning("%s %s 시도 %d/%d 실패: %s", source, target.date, attempt, retries + 1, error)
                if is_non_retryable_error(e) or attempt > retries:
                    failed[f"{source} {target.date}"] = f"{error} (시도 {attempt}회)"
                else:
                    again.append(target)
                continue
            log.info("%s %s: %d건 적재 (batch_id=%s)", source, target.date, out.loaded, batch_id)
            if out.calendar_mismatch and source == "daily_price":
                log.warning("%s: 달력은 휴장인데 시세가 있음 → krx_calendar_overrides.yaml의 open에 추가 검토", target.date)
        pending = again
        if not pending:
            break
        log.info("%s: %d일을 %.0f초 뒤 다시 시도", source, len(pending), delay_seconds)
        sleep(delay_seconds)
    return failed


def collect_all(plans: dict[str, list[Target]], fetch_by_source: dict[str, Fetch], run_id: str,
                new_store: Callable[[], Any]) -> dict[str, str]:
    def one(source: str) -> dict[str, str]:
        cfg = source_config(source)
        return collect_source(
            source, plans[source], fetch_by_source[source], new_store(), run_id,
            retries=int(cfg["empty_retries"]), delay_seconds=60 * float(cfg["empty_retry_delay_minutes"]))

    failures: dict[str, str] = {}
    with ThreadPoolExecutor(len(plans)) as pool:
        for result in pool.map(one, plans):
            failures.update(result)
    return failures


def run_dbt(retries: int, delay_seconds: float, sleep: Callable[[float], None] = time.sleep) -> None:
    for attempt in range(1, retries + 2):
        code = subprocess.run(DBT_COMMAND, cwd=DBT_DIR, check=False).returncode
        if code == 0:
            return
        if attempt <= retries:
            log.warning("dbt 실패 (종료 코드 %d) → %.0f초 뒤 다시 시도", code, delay_seconds)
            sleep(delay_seconds)
    raise RuntimeError(f"dbt build 실패 (종료 코드 {code}, 시도 {retries + 1}회). 자세한 내용은 실행 로그")


def recovery(first: dt.date) -> str:
    return (
        "복구: 날짜마다 gcloud run jobs execute daily-batch --project disclosure-pulse --region asia-northeast3 "
        f"--args=--target-date,{first.isoformat()}"
    )


def run(run_date: dt.date, target_date: dt.date | None = None, skip_collect: bool = False,
        run_id: str = "local", client: Any = None, fetch_by_source: dict[str, Fetch] | None = None) -> dict[str, str]:
    """배치를 한 번 실행하고 실패한 단계 → 오류를 돌려준다. 비어 있으면 성공."""
    monitoring = load_yaml("monitoring.yaml")
    failures: dict[str, str] = {}
    if not skip_collect:
        plans = plan(run_date, target_date)
        if not any(plans.values()):
            log.info("실행일 %s은 휴장일 → 할 일 없음", run_date)
            return failures
        log.info("실행일 %s, 대상 %s", run_date, {s: [str(t.date) for t in ts] for s, ts in plans.items()})
        failures.update(collect_all(
            plans, fetch_by_source or fetchers(), run_id, lambda: BigQueryStore(client or bq_client())))

    cloud = monitoring["cloud"]
    try:
        run_dbt(int(cloud["dbt_retries"]), 60 * float(cloud["dbt_retry_delay_minutes"]))
    except Exception as e:
        failures["dbt_build"] = str(e)

    gap = monitoring["gap_check"]
    try:
        start = dt.date.fromisoformat(str(gap["start_date"]))
        checked = check_gaps(client or bq_client(), start, run_date, int(gap["max_listed_dates"]),
                             load=load_succeeded, recovery=recovery)
        log.info("빈 날 없음: %s부터 거래일 %d일", start, checked)
    except Exception as e:
        failures["check_collection_gaps"] = f"{type(e).__name__}: {e}"
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="클라우드 일 배치")
    parser.add_argument("--run-date", type=dt.date.fromisoformat, help="실행일(KST). 비우면 오늘")
    parser.add_argument("--target-date", type=dt.date.fromisoformat, help="이 날짜 하나만 받는다. 생존 신호를 보내지 않는다")
    parser.add_argument("--skip-collect", action="store_true", help="수집하지 않고 dbt와 빈 날 점검만. 생존 신호를 보내지 않는다")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(levelname)s %(name)s: %(message)s")

    run_date = args.run_date or dt.datetime.now(KST).date()
    execution = os.environ.get("CLOUD_RUN_EXECUTION", "local")
    run_id = f"cloud__{execution}"
    try:
        failures = run(run_date, args.target_date, args.skip_collect, run_id)
    except Exception as e:  # 계획·설정 오류처럼 단계 바깥에서 난 것도 알림 없이 끝나지 않게
        log.exception("배치가 예상하지 못한 오류로 멈춤")
        failures = {"daily_batch": f"{type(e).__name__}: {e}"}

    # Cloud Run의 메모리 지표는 1분짜리 실행에서 비어 있어 직접 남긴다 (Linux는 KB 단위)
    peak = {name: resource.getrusage(who).ru_maxrss // 1024
            for name, who in (("수집", resource.RUSAGE_SELF), ("dbt", resource.RUSAGE_CHILDREN))}
    log.info("메모리 최대(MiB): %s", peak)

    if failures:
        text = failure_message(run_date.isoformat(), execution, failures)
        log.error("%s", text)
        send_slack(text)
    else:
        log.info("배치 성공 (실행일 %s)", run_date)
    if args.target_date is None and not args.skip_collect:
        ping(success=not failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
