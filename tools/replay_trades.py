"""저장한 체결을 원래 시간 간격대로, 또는 N배 빠르게 재생 토픽으로 보낸다.

- 항상 upbit.trade-replay로만 보낸다. 실제 토픽을 고를 수 없게 해서 실험 데이터가 섞이지 않게 한다.
- 키·원본 메시지·파티셔너가 실제와 같아 파티션 쏠림도 그대로 재현된다.
- Kafka 타임스탬프는 재생한 시각이다. 컨슈머의 지연(loaded_at - received_at)을 재기 위해서다.
- 버퍼가 차면 버리지 않고 기다린다. 실시간 수신과 달리 기다려도 데이터가 사라지지 않는다.

    python -m tools.replay_trades --file data/sample.jsonl.gz --speed 10
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Iterator

import yaml
from confluent_kafka import Producer

from streaming.common import PRODUCER_CONFIG
from streaming.upbit_producer import kafka_config

TOPIC = "upbit.trade-replay"
SEQUENTIAL_ID = re.compile(rb'"sequential_id":(\d+)')
ID_STEP = 10**17  # 실제 번호(17자리, 1.8 × 10^16)보다 커서 반복끼리 겹치지 않는다


def read_file(path: Path) -> Iterator[tuple[int, str, bytes]]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            yield row["ms"], row["key"], row["value"].encode()


def amplify(rows: list[tuple[int, str, bytes]], repeat: int) -> Iterator[tuple[int, str, bytes]]:
    """같은 구간을 repeat번 이어 붙인다. 체결 번호를 바꿔 매번 다른 체결이 되게 하고, 종목 비율(쏠림)은 그대로 둔다."""
    span = rows[-1][0] - rows[0][0] + 1 if rows else 0
    for i in range(repeat):
        for ms, key, value in rows:
            yield ms + span * i, key, SEQUENTIAL_ID.sub(lambda m: b'"sequential_id":%d' % (int(m[1]) + i * ID_STEP), value)


def spread_keys(rows: Iterator[tuple[int, str, bytes]], n: int) -> Iterator[tuple[int, str, bytes]]:
    """키를 '종목#번호'로 바꿔 한 종목을 여러 파티션에 흩는다. 종목별 순서는 깨진다 (쏠림이 병목인지 확인하는 실험용)."""
    for i, (ms, key, value) in enumerate(rows):
        yield ms, f"{key}#{i % n}", value


def parse_speed(text: str) -> float:
    """배속. max = 간격 없이 최대한 빠르게."""
    speed = float("inf") if text == "max" else float(text)
    if not speed > 0:
        raise argparse.ArgumentTypeError("0보다 커야 합니다")
    return speed


def replay(
    rows: Iterator[tuple[int, str, bytes]],
    producer: Any,
    speed: float,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    rate: float | None = None,
) -> dict[str, float]:
    """보낸 건수·성공 건수·걸린 시간·예정보다 늦은 최대 시간을 돌려준다. rate가 있으면 배속 대신 초당 건수로 보낸다."""
    sent, max_late, first_ms = 0, 0.0, None
    result = {"delivered": 0}

    def on_delivery(err: Any, _: Any) -> None:
        if err is None:
            result["delivered"] += 1

    started = monotonic()
    for ms, key, value in rows:
        first_ms = ms if first_ms is None else first_ms
        due = started + (sent / rate if rate else (ms - first_ms) / 1000 / speed)
        while (wait := due - monotonic()) > 0:
            producer.poll(0)
            sleep(min(wait, 0.1))
        max_late = max(max_late, monotonic() - due)
        while True:
            try:
                producer.produce(TOPIC, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
    producer.flush(60)
    return {"sent": sent, "seconds": monotonic() - started, "max_late": max_late, **result}


def main() -> None:
    parser = argparse.ArgumentParser(description="저장한 체결을 재생 토픽으로 전송")
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--speed", type=parse_speed, default=1.0, help="배속 (1, 10, 100 …) 또는 max")
    parser.add_argument("--rate", type=float, help="초당 N건으로 일정하게 보낸다 (--speed 대신, 부하 실험용)")
    parser.add_argument("--repeat", type=int, default=1, help="데이터를 N배로 늘린다 (부하 실험용, 최대 90)")
    parser.add_argument("--spread", type=int, help="한 종목을 N개 키로 나눠 쏠림을 없앤다 (부하 실험용)")
    args = parser.parse_args()
    if not 1 <= args.repeat <= 90:  # 체결 번호가 bigint를 넘지 않게
        parser.error("--repeat는 1~90")

    cfg = yaml.safe_load(PRODUCER_CONFIG.read_text(encoding="utf-8"))["kafka"]
    producer = Producer(
        kafka_config(os.environ["KAFKA_BOOTSTRAP_SERVERS"], cfg, lambda e: print(f"Kafka: {e}"))
        | {"client.id": "upbit-replay"}
    )
    rows = amplify(list(read_file(args.file)), args.repeat)
    if args.spread:
        rows = spread_keys(rows, args.spread)
    r = replay(rows, producer, args.speed, rate=args.rate)
    print(
        f"재생 {r['sent']}건, 전송 확인 {r['delivered']}건, {r['seconds']:.1f}초,"
        f" 초당 {r['sent'] / max(r['seconds'], 1e-9):.0f}건, 예정보다 늦은 최대 시간 {r['max_late'] * 1000:.0f}ms"
        + (" (max는 의미 없음)" if args.speed == float("inf") and not args.rate else "")
    )
    if r["delivered"] != r["sent"]:
        raise SystemExit("전송이 확인되지 않은 메시지가 있습니다")


if __name__ == "__main__":
    main()
