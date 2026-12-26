"""클라우드 일 배치의 순서·재시도·알림 규칙. 네트워크와 BigQuery는 쓰지 않는다."""
import datetime as dt
import re
from pathlib import Path

import pytest

from cloud import daily_batch, notify
from ingestion.krx_calendar import Target
from ingestion.sources.base import FetchResult
from ingestion.sources.dart import DartError

ROOT = Path(__file__).resolve().parent.parent
D = dt.date
THU, FRI = D(2026, 12, 3), D(2026, 12, 4)


class FakeStore:
    client = None

    def __init__(self):
        self.done = []

    def start_batch(self, *a):
        pass

    def complete_batch(self, conn, batch_id, source, day, records, total):
        self.done.append(batch_id)
        return len(records)

    def fail_batch(self, conn, batch_id, error, total=None):
        self.done.append(f"failed:{batch_id}")


def one_row(day):
    return FetchResult(total_count=1, records=[({}, {})], pages=1)


def collect(fetch, retries=2, targets=(Target(THU, True), Target(FRI, True))):
    store, waits = FakeStore(), []
    failed = daily_batch.collect_source("dart_disclosure", list(targets), fetch, store, "r", retries, 600, waits.append)
    return failed, store.done, waits


def test_only_the_failed_date_is_retried():
    seen = []

    def fetch(day):
        seen.append(day)
        if day == FRI and seen.count(FRI) == 1:
            raise RuntimeError("일시 오류")
        return one_row(day)

    failed, _, waits = collect(fetch)
    assert failed == {} and seen == [THU, FRI, FRI] and waits == [600]


def test_gives_up_after_retries_and_reports_the_date():
    failed, done, waits = collect(lambda d: FetchResult(total_count=0), retries=2, targets=[Target(FRI, True)])
    assert list(failed) == ["dart_disclosure 2026-12-04"] and "시도 3회" in failed["dart_disclosure 2026-12-04"]
    assert len(done) == 3 and waits == [600, 600]  # 마지막 실패 뒤에는 기다리지 않는다


def test_bad_key_is_not_retried():
    def fetch(day):
        raise DartError("API 오류 010", retryable=False)

    failed, _, waits = collect(fetch, targets=[Target(FRI, True)])
    assert len(failed) == 1 and waits == []


def test_plan_matches_the_airflow_rule():
    plans = daily_batch.plan(D(2026, 12, 28), None)  # 월요일. 12/25(금)는 휴장
    assert [t.date for t in plans["daily_price"]] == [D(2026, 12, 24), D(2026, 12, 25)]
    assert [t.date for t in plans["dart_disclosure"]] == [D(2026, 12, 24 + i) for i in range(4)]


@pytest.fixture
def steps(monkeypatch):
    """run()의 바깥 단계를 가짜로 바꾸고 부른 순서를 기록한다."""
    called = []
    monkeypatch.setattr(daily_batch, "collect_all", lambda *a: called.append("collect") or {})
    monkeypatch.setattr(daily_batch, "run_dbt", lambda *a: called.append("dbt"))
    monkeypatch.setattr(daily_batch, "check_gaps", lambda *a, **k: called.append("gaps") or 1)
    monkeypatch.setattr(daily_batch, "bq_client", lambda: None)
    monkeypatch.setattr(daily_batch, "fetchers", dict)
    monkeypatch.setattr(daily_batch, "ping", lambda success: called.append(f"ping:{success}"))
    monkeypatch.setattr(daily_batch, "send_slack", lambda text: called.append("slack"))
    return called


def test_success_sends_one_signal(steps):
    assert daily_batch.main(["--run-date", "2026-12-28"]) == 0
    assert steps == ["collect", "dbt", "gaps", "ping:True"]


def test_collection_failure_still_runs_dbt_and_ends_as_failure(steps, monkeypatch):
    monkeypatch.setattr(daily_batch, "collect_all", lambda *a: {"daily_price 2026-12-24": "0건"})
    assert daily_batch.main(["--run-date", "2026-12-28"]) == 1
    assert steps == ["dbt", "gaps", "slack", "ping:False"]


def test_holiday_does_nothing_but_still_signals(steps):
    assert daily_batch.main(["--run-date", "2026-12-25"]) == 0
    assert steps == ["ping:True"]


def test_manual_date_does_not_signal(steps):
    assert daily_batch.main(["--run-date", "2026-12-28", "--target-date", "2026-12-23"]) == 0
    assert steps == ["collect", "dbt", "gaps"]


def test_unexpected_error_is_reported(steps, monkeypatch):
    def broken(*a):
        raise ValueError("달력 범위 밖")

    monkeypatch.setattr(daily_batch, "plan", broken)
    assert daily_batch.main(["--run-date", "2026-12-28"]) == 1
    assert steps == ["slack", "ping:False"]


def test_notify_never_raises_or_logs_the_address(monkeypatch, caplog):
    secret = "https://hc-ping.example/secret-uuid"
    monkeypatch.setenv(notify.PING_ENV, secret)

    def refuse(url, timeout):
        raise notify.requests.ConnectionError(f"cannot reach {url}")

    monkeypatch.setattr(notify.requests, "get", refuse)
    assert notify.ping(True) is False
    assert "secret-uuid" not in caplog.text and "ConnectionError" in caplog.text


def test_failure_message_masks_keys(monkeypatch):
    monkeypatch.setenv("DART_API_KEY", "abc123")
    text = notify.failure_message("2026-12-28", "daily-batch-x", {"dart_disclosure 2026-12-24": "url?crtfc_key=abc123"})
    assert "abc123" not in text and "daily-batch-x" in text


def test_image_uses_the_same_versions_as_local():
    def pins(name):
        return dict(re.findall(r"^([\w-]+)==([\w.]+)", (ROOT / name).read_text(encoding="utf-8"), re.M))

    image = pins("cloud/requirements.txt")
    assert image["dbt-core"] == pins("requirements-dbt.txt")["dbt-core"] == pins("requirements-bigquery.txt")["dbt-core"]
    assert image["dbt-bigquery"] == pins("requirements-bigquery.txt")["dbt-bigquery"]
    assert image["exchange_calendars"] == pins("requirements.txt")["exchange_calendars"]
