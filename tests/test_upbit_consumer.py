import datetime as dt

import pytest

pytest.importorskip("confluent_kafka")
psycopg = pytest.importorskip("psycopg")

from confluent_kafka import KafkaException

from streaming.upbit_consumer import UpbitConsumer, next_offsets, to_row

CONFIG = {"batch_max_messages": 500, "batch_max_seconds": 0, "db_backoff_max_sec": 0.01, "report_interval_sec": 3600}


class Msg:
    def __init__(self, offset, partition=0, topic="t", value=b"{}"):
        self._v = (topic, partition, offset, value)

    def topic(self):
        return self._v[0]

    def partition(self):
        return self._v[1]

    def offset(self):
        return self._v[2]

    def value(self):
        return self._v[3]

    def timestamp(self):
        return (1, 1_798_009_659_997)

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, calls, batches, during_retry=(), commit_error=None):
        self.calls, self.batches, self.during_retry = calls, list(batches), list(during_retry)
        self.commit_error = commit_error

    def consume(self, n, timeout):
        return self.batches.pop(0) if self.batches else []

    def poll(self, _):
        return self.during_retry.pop(0) if self.during_retry else None

    def commit(self, offsets, asynchronous):
        self.calls.append(("commit", [(o.topic, o.partition, o.offset) for o in offsets]))
        if self.commit_error:
            raise self.commit_error

    def assignment(self):
        return []

    def pause(self, _):
        self.calls.append("pause")

    def resume(self, _):
        self.calls.append("resume")

    def close(self):
        pass


class FakeWriter:
    rejected = 0

    def __init__(self, calls, failures=()):
        self.calls, self.failures = calls, list(failures)

    def write(self, batch):
        if self.failures:
            raise self.failures.pop(0)
        self.calls.append(("write", [m.offset() for m in batch]))

    def close(self):
        pass


def test_saved_to_db_before_offset_commit():
    calls = []
    UpbitConsumer(CONFIG, FakeConsumer(calls, [[Msg(5), Msg(6)]]), FakeWriter(calls)).step()
    assert calls == [("write", [5, 6]), ("commit", [("t", 0, 7)])]


def test_unexpected_db_error_does_not_commit():
    calls = []
    app = UpbitConsumer(CONFIG, FakeConsumer(calls, [[Msg(5)]]), FakeWriter(calls, [psycopg.ProgrammingError("x")]))
    with pytest.raises(psycopg.ProgrammingError):
        app.step()
    assert calls == []


def test_db_outage_keeps_batch_and_messages_received_meanwhile():
    calls = []
    app = UpbitConsumer(
        CONFIG, FakeConsumer(calls, [[Msg(5)]], during_retry=[Msg(9, partition=1)]),
        FakeWriter(calls, [psycopg.OperationalError("down")]),
    )
    app.step()
    assert calls[0] == "pause"
    assert calls[-3:] == [("write", [5, 9]), "resume", ("commit", [("t", 0, 6), ("t", 1, 10)])]


def test_stop_during_db_outage_leaves_batch_uncommitted():
    calls = []
    app = UpbitConsumer(
        CONFIG | {"db_backoff_max_sec": 5}, FakeConsumer(calls, [[Msg(5)]]),
        FakeWriter(calls, [psycopg.OperationalError("down")]),
    )
    app.stop.set()
    app.step()
    assert calls == [] and app.saved == 0


def test_commit_failure_after_save_is_not_fatal():
    calls = []
    app = UpbitConsumer(
        CONFIG, FakeConsumer(calls, [[Msg(5)]], commit_error=KafkaException("rebalance")), FakeWriter(calls)
    )
    app.step()
    assert app.saved == 1


def test_next_offsets_per_topic_and_partition():
    got = next_offsets([Msg(3), Msg(4), Msg(9, partition=2), Msg(1, topic="u")])
    assert sorted((o.topic, o.partition, o.offset) for o in got) == [("t", 0, 5), ("t", 2, 10), ("u", 0, 2)]


def test_row_keeps_payload_text_and_received_time():
    value = b'{"trade_price":64003000.00000000}'
    payload, partition, offset, received_at = to_row(Msg(7, partition=3, value=value))
    assert (payload.encode(), partition, offset) == (value, 3, 7)
    assert received_at == dt.datetime(2026, 12, 23, 7, 7, 39, 997000, tzinfo=dt.timezone.utc)
