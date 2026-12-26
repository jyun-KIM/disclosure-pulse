import argparse

import pytest

pytest.importorskip("confluent_kafka")

from tools.export_trades import parse_kst, write_file
from tools.replay_trades import TOPIC, amplify, parse_speed, read_file, replay, spread_keys

VALUE = '{"code":"KRW-BTC","trade_price":64003000.00000000,"sequential_id":1}'


class Clock:
    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class FakeProducer:
    def __init__(self, clock, full_times=0):
        self.clock, self.full_times, self.sent = clock, full_times, []

    def produce(self, topic, key, value, on_delivery):
        if self.full_times:
            self.full_times -= 1
            raise BufferError
        self.sent.append((round(self.clock.now, 3), topic, key, value))
        on_delivery(None, None)

    def poll(self, _):
        return 0

    def flush(self, _):
        return 0


def rows():
    return iter([(1_000, "A", b"1"), (6_000, "B", b"2"), (11_000, "A", b"3")])


@pytest.mark.parametrize("speed, times", [(1, [0, 5, 10]), (10, [0, 0.5, 1]), (float("inf"), [0, 0, 0])])
def test_replay_keeps_intervals_divided_by_speed(speed, times):
    clock = Clock()
    producer = FakeProducer(clock)
    result = replay(rows(), producer, speed, clock.monotonic, clock.sleep)
    assert [s[0] for s in producer.sent] == pytest.approx(times, abs=0.001)
    assert {s[1] for s in producer.sent} == {TOPIC} and TOPIC != "upbit.trade"
    assert (result["sent"], result["delivered"]) == (3, 3)


def test_full_buffer_waits_instead_of_dropping():
    clock = Clock()
    producer = FakeProducer(clock, full_times=5)
    assert replay(rows(), producer, float("inf"), clock.monotonic, clock.sleep)["delivered"] == 3


def test_file_round_trip_keeps_original_text(tmp_path):
    path = tmp_path / "sub" / "x.jsonl.gz"
    write_file(path, [(5, 0, 0, "KRW-BTC", VALUE)])
    assert list(read_file(path)) == [(5, "KRW-BTC", VALUE.encode())]
    assert [p.name for p in path.parent.iterdir()] == ["x.jsonl.gz"]


def test_naive_time_is_kst_and_bad_speed_is_rejected():
    assert parse_kst("2026-12-23 09:00").utcoffset().total_seconds() == 9 * 3600
    for bad in ("0", "-1", "nan"):
        with pytest.raises(argparse.ArgumentTypeError):
            parse_speed(bad)


def test_amplify_makes_distinct_trades_and_keeps_key_ratio():
    rows = [(100, "KRW-BTC", b'{"code":"KRW-BTC","sequential_id":17981728542010000}'), (130, "KRW-XRP", b'{"sequential_id":5}')]
    out = list(amplify(rows, 3))
    assert [r[1] for r in out] == ["KRW-BTC", "KRW-XRP"] * 3
    assert out[:2] == rows and len({r[2] for r in out}) == 6
    assert [r[0] for r in out] == sorted(r[0] for r in out)
    assert b'"sequential_id":217981728542010000' in out[4][2]


def test_rate_overrides_original_spacing():
    clock = [0.0]

    class Producer:
        sent_at = []

        def produce(self, *_, on_delivery, **__):
            self.sent_at.append(clock[0])
            on_delivery(None, None)

        def poll(self, _):
            pass

        def flush(self, _):
            pass

    rows = [(ms, "K", b"{}") for ms in (0, 5_000_000, 9_000_000)]  # 원래는 몇 시간 간격
    replay(iter(rows), Producer(), 1.0, lambda: clock[0], lambda s: clock.__setitem__(0, clock[0] + s), rate=10)
    assert Producer.sent_at == pytest.approx([0, 0.1, 0.2])


def test_spread_keys_changes_only_the_key():
    rows = [(i, "KRW-BTC", b"%d" % i) for i in range(5)]
    out = list(spread_keys(iter(rows), 2))
    assert [r[1] for r in out] == ["KRW-BTC#0", "KRW-BTC#1"] * 2 + ["KRW-BTC#0"]
    assert [(r[0], r[2]) for r in out] == [(r[0], r[2]) for r in rows]
