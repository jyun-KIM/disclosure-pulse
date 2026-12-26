import datetime as dt

import pytest

pytest.importorskip("psycopg")

from streaming.monitor import Measure, Offsets, alert_text, judge, watch
from tools.reconcile_trades import next_windows

UTC = dt.timezone.utc


class KafkaException(Exception):
    pass


def measure(first, last, **kwargs):
    return Measure(90, first and Offsets(*first), last and Offsets(*last), **kwargs)


@pytest.mark.parametrize(
    "first, last, rejected, expected",
    [
        ((100, 0), (800, 3), 0, []),
        ((100, 0), (100, 0), 0, ["producer_stalled"]),
        ((9000, 5000), (9700, 4000), 0, ["consumer_lagging"]),
        ((9000, 30), (9200, 230), 0, ["consumer_stalled"]),  # 거래가 뜸해 조금만 밀려도 잡는다
        ((9000, 0), (9200, 200), 0, []),  # 처음에 밀린 것이 없었으면 다음 점검에서 판단
        ((9000, 5000), (9700, 10), 0, []),  # 재시작 직후 따라잡는 중
        (None, None, 0, ["kafka_down"]),
        ((100, 0), (800, 0), 2, ["rejected"]),
    ],
)
def test_judge(first, last, rejected, expected):
    assert judge(measure(first, last, rejected=rejected), lag_threshold=1000) == expected


def test_watch_reads_twice_and_measures_awake_time():
    reads, clock = iter([Offsets(10, 0), Offsets(730, 2)]), iter([0.0, 90.5])
    slept = []
    m = watch(lambda: next(reads), 90, sleep=slept.append, monotonic=lambda: next(clock))
    assert (slept, m.seconds, m.produced) == ([90], 90.5, 720)


def test_watch_kafka_down_is_a_result_but_bugs_are_not_hidden():
    def down():
        raise KafkaException("x")

    assert judge(watch(down, 90, sleep=lambda _: None), 1000) == ["kafka_down"]

    def bug():
        raise KeyError("x")

    with pytest.raises(KeyError):
        watch(bug, 90, sleep=lambda _: None)


def test_alert_only_on_change():
    stalled = measure((1, 0), (1, 0), problems=["producer_stalled"])
    ok = measure((1, 0), (9, 0), problems=[])
    assert "발생" in alert_text([], stalled)
    assert alert_text(["producer_stalled"], stalled) is None
    assert "복구" in alert_text(["producer_stalled"], ok)
    assert alert_text([], ok) is None


def test_rejected_alerts_every_time_but_never_recovers():
    bad = measure((1, 0), (9, 0), rejected=1, problems=["rejected"])
    assert "발생" in alert_text(["rejected"], bad)
    assert alert_text(["rejected"], measure((1, 0), (9, 0), problems=[])) is None


CFG = {"settle_seconds": 120, "max_hours": 24, "max_age_hours": 160}
NOW = dt.datetime(2026, 12, 25, 12, tzinfo=UTC)


def test_next_windows_continue_without_overlap_or_hole():
    last = NOW - dt.timedelta(hours=50)
    windows = next_windows(last, last, NOW, NOW, CFG)
    assert windows[0][0] == last and windows[-1][1] == NOW - dt.timedelta(seconds=120)
    assert all(a[1] == b[0] for a, b in zip(windows, windows[1:]))
    assert max(b - a for a, b in windows) == dt.timedelta(hours=24)


def test_next_windows_first_run_nothing_new_and_too_old():
    first = NOW - dt.timedelta(hours=1)
    assert next_windows(None, first, NOW, NOW, CFG)[0][0] == first
    assert next_windows(NOW, first, NOW, NOW, CFG) == []
    assert next_windows(NOW - dt.timedelta(days=30), first, NOW, NOW, CFG)[0][0] == NOW - dt.timedelta(hours=160)


def test_next_windows_wait_for_lagging_consumer():
    """컨슈머가 3시간 밀려 있으면 저장된 데까지만 대조한다. 나머지를 유실로 세면 안 된다."""
    stored = NOW - dt.timedelta(hours=3)
    windows = next_windows(NOW - dt.timedelta(hours=5), NOW, stored, NOW, CFG)
    assert windows[-1][1] == stored - dt.timedelta(seconds=120)
