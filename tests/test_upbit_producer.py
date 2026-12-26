import json

import pytest

pytest.importorskip("confluent_kafka")
pytest.importorskip("websockets")

from websockets.exceptions import ConnectionClosedError

from streaming.upbit_producer import Loss, UpbitProducer, backoff_seconds, kafka_config

CONFIG = {
    "websocket": {
        "url": "ws://test", "codes": ["KRW-BTC", "KRW-ETH"], "open_timeout_sec": 1, "ping_interval_sec": 20,
        "ping_timeout_sec": 20, "idle_timeout_sec": 60, "missing_code_after_sec": 10, "backoff_max_sec": 0,
        "silence_sec": 30,
    },
    "kafka": {"trade_topic": "t", "event_topic": "e", "flush_timeout_sec": 1},
    "report_interval_sec": 60,
}


class Clock:
    def __init__(self):
        self.ms = 1_000_000

    def now_ms(self):
        return self.ms

    def monotonic(self):
        return self.ms / 1000


class FakeKafka:
    def __init__(self, capacity=1000):
        self.capacity = capacity
        self.sent = []

    def produce(self, topic, value, key=None, timestamp=0, on_delivery=None):
        if len(self.sent) >= self.capacity:
            raise BufferError
        self.sent.append((topic, key, value, timestamp))

    def poll(self, _):
        return 0

    def flush(self, _):
        return 0

    def __len__(self):
        return 0

    def events(self, kind):
        found = [json.loads(v) for t, _, v, _ in self.sent if t == "e"]
        return [e for e in found if e["event"] == kind]

    def trades(self):
        return [x for x in self.sent if x[0] == "t"]


class FakeSocket:
    """script의 항목을 차례로 돌려준다. 예외는 던지고, 함수는 실행한다."""

    def __init__(self, script):
        self.script = script

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def send(self, _):
        pass

    def recv(self, timeout):
        item = self.script.pop(0)
        if callable(item):
            item = item()
        if isinstance(item, Exception):
            raise item
        return item


def trade(code="KRW-BTC", sid=1, sent=None, kind="REALTIME"):
    # 숫자 표기(64003000.00000000)까지 그대로 보존되는지 보려고 json.dumps를 쓰지 않는다
    extra = f',"timestamp":{sent},"stream_type":"{kind}"' if sent else ""
    return f'{{"type":"trade","code":"{code}","trade_price":64003000.00000000,"sequential_id":{sid}{extra}}}'.encode()


def run(tmp_path, *sockets, kafka=None):
    """각 소켓 대본을 차례로 연결하고, 다 쓰면 멈춘다."""
    clock = Clock()
    kafka = FakeKafka() if kafka is None else kafka
    scripts = [s(clock) if callable(s) else s for s in sockets]

    def connect(*_, **__):
        if not scripts:
            producer.stop.set()
            raise OSError("끝")
        script = scripts.pop(0)
        if isinstance(script, Exception):
            raise script
        return FakeSocket(script)

    producer = UpbitProducer(
        CONFIG, lambda _: kafka, connect, clock.now_ms, clock.monotonic, tmp_path / "heartbeat"
    )
    return producer, producer.run(), kafka


def advance(clock, sec, result):
    def step():
        clock.ms += int(sec * 1000)
        return result
    return step


CLOSED = ConnectionClosedError(None, None)


def test_message_is_sent_unchanged_with_code_key_and_received_time(tmp_path):
    _, exit_code, kafka = run(tmp_path, [trade(), CLOSED])
    assert kafka.trades() == [("t", "KRW-BTC", trade(), 1_000_000)]
    assert exit_code == 0


def test_gap_spans_last_message_to_first_message_after_reconnect(tmp_path):
    _, _, kafka = run(
        tmp_path,
        lambda c: [trade(sid=1), advance(c, 5, CLOSED)],
        OSError("재연결 실패"),
        lambda c: [advance(c, 30, trade(sid=2)), trade(sid=3), CLOSED],
    )
    gaps = kafka.events("gap")
    assert [(g["from_ms"], g["to_ms"]) for g in gaps] == [(1_000_000, 1_035_000)]
    assert "ConnectionClosedError" in gaps[0]["reason"]  # 재연결 실패가 아니라 처음 끊긴 원인


HOUR = 3_600_000


def test_gap_uses_exchange_time_when_local_clock_is_late_after_sleep(tmp_path):
    """절전 2시간: 우리 시계는 10초만 흐른 것으로 보이지만 거래소 시각으로는 2시간이 비었다."""
    base = 1_000_000
    _, _, kafka = run(
        tmp_path,
        lambda c: [trade(sid=1, sent=base), advance(c, 10, CLOSED)],
        # 재연결 직후 스냅샷은 과거 체결이라 구간의 끝이 될 수 없다
        [trade(sid=2, sent=base + HOUR, kind="SNAPSHOT"), trade(sid=3, sent=base + 2 * HOUR), CLOSED],
    )
    (gap,) = kafka.events("gap")
    assert gap["to_ms"] - gap["from_ms"] == 10_000
    assert (gap["from_exchange_ms"], gap["to_exchange_ms"]) == (base, base + 2 * HOUR)


def test_jump_in_exchange_time_without_disconnect_is_a_gap(tmp_path):
    _, _, kafka = run(tmp_path, [trade(sid=1, sent=1000), trade(sid=2, sent=31_000), trade(sid=3, sent=61_001), CLOSED])
    assert [(g["reason"], g["from_exchange_ms"], g["to_exchange_ms"]) for g in kafka.events("gap")] == [("silence", 31_000, 61_001)]


def test_ready_marks_first_live_trade_once(tmp_path):
    _, _, kafka = run(
        tmp_path, [trade(sid=1, sent=500, kind="SNAPSHOT"), trade(sid=2, sent=9000), trade(sid=3, sent=9100), CLOSED], [trade(sid=4, sent=9200), CLOSED]
    )
    (ready,), (start,) = kafka.events("ready"), kafka.events("start")
    assert ready["first_exchange_ms"] == 9000 and ready["instance"] == start["instance"]


def test_no_gap_event_before_first_message(tmp_path):
    _, _, kafka = run(tmp_path, OSError("첫 연결 실패"), [trade(), CLOSED])
    assert kafka.events("gap") == []
    assert len(kafka.events("start")) == 1


def test_silent_connection_is_reconnected(tmp_path):
    _, _, kafka = run(
        tmp_path, lambda c: [trade(sid=1), advance(c, 61, TimeoutError())], [trade(sid=2), CLOSED]
    )
    assert "체결 없음" in kafka.events("gap")[0]["reason"]


def test_error_response_reconnects_and_is_not_stored(tmp_path):
    _, _, kafka = run(tmp_path, [trade(), b'{"error":{"name":"TOO_MANY_REQUEST"}}'], [trade(sid=2), CLOSED])
    assert len(kafka.trades()) == 2
    assert "TOO_MANY_REQUEST" in kafka.events("gap")[0]["reason"]


def test_code_without_messages_is_warned(tmp_path, caplog):
    run(tmp_path, lambda c: [trade("KRW-BTC"), advance(c, 11, trade("KRW-BTC")), CLOSED])
    assert "['KRW-ETH']" in caplog.text


def test_full_buffer_counts_loss_and_reports_when_space_returns(tmp_path):
    kafka = FakeKafka(capacity=3)  # start·ready 이벤트 2 + 체결 1

    def recover(clock):
        def step():
            kafka.capacity = 1000
            clock.ms += 61_000
            return trade(sid=4)
        return step

    producer, _, _ = run(
        tmp_path, lambda c: [trade(sid=1), advance(c, 1, trade(sid=2)), advance(c, 1, trade(sid=3)), recover(c), CLOSED],
        kafka=kafka,
    )
    assert len(kafka.trades()) == 2 and producer.received == 4
    loss = kafka.events("loss")
    assert [(e["reason"], e["count"], e["from_ms"], e["to_ms"]) for e in loss] == [
        ("buffer_full", 2, 1_001_000, 1_002_000)
    ]


def test_repeated_kafka_error_is_logged_once_and_fatal_stops(tmp_path, caplog):
    class Error:
        def __init__(self, fatal):
            self._fatal = fatal

        def code(self):
            return -193

        def fatal(self):
            return self._fatal

        def __str__(self):
            return "broker down"

    producer, _, _ = run(tmp_path, [trade(), CLOSED])
    producer.stop.clear()
    for _ in range(5):
        producer._on_kafka_error(Error(fatal=False))
    assert caplog.text.count("Kafka: broker down") == 1 and not producer.stop.is_set()
    producer._on_kafka_error(Error(fatal=True))
    assert producer.stop.is_set() and producer._shutdown() == 1


def test_loss_resets_after_take():
    loss = Loss("x")
    loss.add(5, 105), loss.add(3, 103), loss.add(4, 104)
    assert loss.take() == {
        "reason": "x", "count": 3, "from_ms": 3, "to_ms": 5, "from_exchange_ms": 103, "to_exchange_ms": 105
    }
    assert loss.take() is None


def test_backoff_doubles_up_to_maximum():
    assert [backoff_seconds(n, 30, lambda: 1.0) for n in (0, 1, 2, 5, 5000)] == [1, 2, 4, 30, 30]
    assert backoff_seconds(0, 30, lambda: 0.0) == 0.5


def test_partitioner_is_pinned():
    cfg = kafka_config("x", {"buffer_max_messages": 1, "buffer_max_kbytes": 1}, print)
    assert cfg["partitioner"] == "murmur2_random" and cfg["enable.idempotence"] is True
