import datetime as dt
from types import SimpleNamespace

from dags.common import alerts

SOURCES = {"collect_daily_price": "daily_price", "dbt_build": "dbt"}


def _context(task_id="collect_daily_price", rendered_map_index="2026-12-04", exception=None, params=None):
    ti = SimpleNamespace(
        dag_id="daily_batch",
        task_id=task_id,
        run_id="scheduled__2026-12-07T05:00:00+00:00",
        try_number=7,
        max_tries=6,
        rendered_map_index=rendered_map_index,
        log_url="http://localhost:8080/dags/daily_batch/runs/x/tasks/collect_daily_price/mapped/0?try_number=7",
    )
    # 05:00 UTC = 14:00 KST
    dag_run = SimpleNamespace(run_after=dt.datetime(2026, 12, 7, 5, 0, tzinfo=dt.timezone.utc))
    return {"ti": ti, "dag_run": dag_run, "exception": exception, "params": params or {}}


def test_message_has_date_source_error_and_link():
    exc = RuntimeError("daily_price 2026-12-04: 거래일 예상인데 0건")
    text = alerts.format_failure_message(alerts.failure_info_from_context(_context(exception=exc), SOURCES))
    assert "`collect_daily_price`" in text
    assert "대상 날짜: 2026-12-04 (실행일 2026-12-07 KST)" in text
    assert "소스: daily_price" in text
    assert "시도: 7/7" in text
    assert "RuntimeError: daily_price 2026-12-04: 거래일 예상인데 0건" in text
    assert "<http://localhost:8080/dags/daily_batch/runs/x/tasks/collect_daily_price/mapped/0?try_number=7|" in text


def test_unmapped_task_uses_manual_target_date_and_unknown_source():
    ctx = _context(task_id="ensure_raw_tables", rendered_map_index=None, params={"target_date": "2026-11-20"})
    info = alerts.failure_info_from_context(ctx, SOURCES)
    assert info.target_date == "2026-11-20"
    assert info.source == "-"
    assert "예외 정보 없음" in info.error


def test_error_masks_api_keys_escapes_and_truncates():
    env = {"DART_API_KEY": "SECRETKEY123"}
    text = alerts.describe_error(ValueError("url?crtfc_key=SECRETKEY123 <b>"), env)
    assert "SECRETKEY123" not in text and "***" in text
    escaped = alerts._slack_escape(text)
    assert "<b>" not in escaped and "&lt;b&gt;" in escaped
    long = alerts.describe_error(ValueError("x" * 2000), env)
    assert len(long) < alerts.MAX_ERROR_CHARS + 20 and long.endswith("…(생략)")


def test_callback_sends_once_and_never_raises(monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "send_alert", lambda text, conn_id: sent.append((text, conn_id)))
    alerts.task_failure_alert(SOURCES)(_context(exception=RuntimeError("boom")))
    assert len(sent) == 1 and sent[0][1] == "slack_alert" and "boom" in sent[0][0]

    # 메시지 조립이 깨져도(ti 필드 누락) 예외 없이 최소 메시지를 보낸다
    sent.clear()
    alerts.task_failure_alert(SOURCES)({"ti": SimpleNamespace(dag_id="d", task_id="t")})
    assert len(sent) == 1 and "d.t" in sent[0][0]


def test_send_alert_without_webhook_only_logs(caplog):
    # 호스트 venv에는 Airflow가 없다 → Connection을 못 찾은 것과 같은 경로 (미설정 → 로그만)
    assert alerts.send_alert("테스트 알림") is False
    assert "Slack 웹훅 미설정" in caplog.text and "테스트 알림" in caplog.text


def test_run_failure_message_lists_failed_tasks():
    dag_run = SimpleNamespace(run_id="scheduled__x")
    failed = [SimpleNamespace(task_id="collect_daily_price", map_index=0), SimpleNamespace(task_id="dbt_build", map_index=-1)]
    text = alerts.format_run_failure_message(dag_run, failed, "2026-12-08")
    assert "실행 실패 요약" in text
    assert "실패 태스크: 2개" in text
    assert "collect_daily_price" in text and "map_index=0" in text
    assert "dbt_build" in text


def test_run_failure_callback_sends_one_summary(monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "send_alert", lambda text, conn_id: sent.append((text, conn_id)))
    calls = []

    def breadcrumbs(dag_id, run_id):
        # Airflow 3 Task SDK(RuntimeTaskInstance.get_task_breadcrumbs)와 같은 모양: 끝난 태스크만, dict
        calls.append((dag_id, run_id))
        return [
            {"task_id": "ensure_raw_tables", "map_index": -1, "state": "success"},
            {"task_id": "collect_daily_price", "map_index": 0, "state": "failed"},
            {"task_id": "collect_dart_disclosure", "map_index": 1, "state": "upstream_failed"},
            {"task_id": "fail_run_if_any_task_failed", "map_index": -1, "state": "failed"},
        ]

    watcher = SimpleNamespace(task_id="fail_run_if_any_task_failed", dag_id="daily_batch", get_task_breadcrumbs=breadcrumbs)
    # 실제 Airflow 3의 context dag_run에는 get_task_instances()가 없다 → 쓰면 안 됨
    dag_run = SimpleNamespace(run_id="scheduled__x", run_after=dt.datetime(2026, 12, 8, 5, 0, tzinfo=dt.timezone.utc))
    alerts.run_failure_alert()({"ti": watcher, "dag_run": dag_run})
    assert calls == [("daily_batch", "scheduled__x")]
    assert len(sent) == 1
    text = sent[0][0]
    assert "실패 태스크: 1개" in text
    assert "collect_daily_price" in text and "map_index=0" in text
    assert "fail_run_if_any_task_failed" not in text and "ensure_raw_tables" not in text


def test_run_failure_callback_falls_back_when_lookup_fails(monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "send_alert", lambda text, conn_id: sent.append(text))
    watcher = SimpleNamespace(task_id="fail_run_if_any_task_failed", dag_id="daily_batch")  # breadcrumbs API 없음
    alerts.run_failure_alert()({"ti": watcher, "dag_run": SimpleNamespace(run_id="scheduled__x", run_after=None)})
    assert len(sent) == 1 and "DAG 실행 실패: daily_batch" in sent[0]
