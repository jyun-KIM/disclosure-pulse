"""BigQuery 저장소 테스트. 클라이언트 대신 적재 호출을 기록하는 가짜를 쓴다."""
import datetime as dt

import pytest

pytest.importorskip("google.cloud.bigquery")

from ingestion.bq_store import BigQueryStore, load_succeeded
from ingestion.collect import EmptyOnTradingDay, run_collection
from ingestion.sources.base import FetchResult

DAY = dt.date(2026, 12, 23)
NOW = dt.datetime(2026, 12, 24, 5, tzinfo=dt.timezone.utc)


class FakeClient:
    def __init__(self, fail_on=None):
        self.loads = []
        self.fail_on = fail_on

    def load_table_from_json(self, rows, table_id, job_config, location):
        name = table_id.split(".")[-1]
        client = self

        class Job:
            def result(self):
                if name == client.fail_on:
                    raise RuntimeError("적재 실패")
                assert job_config.write_disposition == "WRITE_APPEND"  # 다른 날짜를 지우지 않는다
                client.loads.append((name, rows))

        return Job()


def collect(client, records, expected=True, source="daily_price"):
    store = BigQueryStore(client, now=lambda: NOW)
    result = FetchResult(total_count=len(records), records=records, pages=1)
    return run_collection(client, source, "b1", DAY, expected, lambda d: result, store=store)


def test_rows_are_loaded_before_the_success_record():
    client = FakeClient()
    assert collect(client, [({"srtnCd": "005930", "basDt": "20261223", "clpr": "1"}, {"pageNo": 1})]).loaded == 1
    assert [name for name, _ in client.loads] == ["daily_price", "ingestion_batch"]
    row, batch = client.loads[0][1][0], client.loads[1][1][0]
    assert (row["srtn_cd"], row["bas_dt"], row["payload"]["clpr"]) == ("005930", "20261223", "1")
    assert (batch["status"], batch["api_total_count"], batch["loaded_count"]) == ("success", 1, 1)


def test_no_success_record_when_rows_fail_to_load():
    client = FakeClient(fail_on="daily_price")
    with pytest.raises(RuntimeError):
        collect(client, [({"srtnCd": "005930"}, {})])
    (name, rows), = client.loads
    assert name == "ingestion_batch" and rows[0]["status"] == "failed" and rows[0]["loaded_count"] == 0


def test_empty_trading_day_is_recorded_as_failed():
    client = FakeClient()
    with pytest.raises(EmptyOnTradingDay):
        collect(client, [])
    assert client.loads[0][1][0]["status"] == "failed"


def test_empty_closed_day_is_success_without_rows():
    client = FakeClient()
    assert collect(client, [], expected=False, source="dart_disclosure").loaded == 0
    assert [name for name, _ in client.loads] == ["ingestion_batch"]
    assert client.loads[0][1][0]["status"] == "success"


def test_load_succeeded_groups_dates_by_source():
    class Client:
        def query_and_wait(self, sql):
            assert "status = 'success'" in sql and "2026-12-01" in sql
            return [("daily_price", DAY), ("dart_disclosure", DAY)]

    assert load_succeeded(Client(), dt.date(2026, 12, 1)) == {"daily_price": {DAY}, "dart_disclosure": {DAY}}
