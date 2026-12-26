"""재생 토픽에 쌓인 메시지를 컨슈머가 다 저장할 때까지 지켜보고 처리량을 잰다 (부하 실험용).

먼저 replay_trades로 데이터를 넣어 두고, 이 도구를 켠 다음 컨슈머를 띄운다.
처리량 = 저장 건수 / (첫 묶음 ~ 마지막 묶음 저장 시각). 컨슈머가 뜨고 파티션을 받는 시간은 빠진다.

    python -m tools.drain_test
"""

from __future__ import annotations

import os
import time

import yaml
from confluent_kafka import Consumer, TopicPartition

from streaming.common import CONSUMER_CONFIG, warehouse_connect

TOPIC, TABLE = "upbit.trade-replay", "raw.upbit_trade_replay"


def main() -> None:
    group = yaml.safe_load(CONSUMER_CONFIG.read_text(encoding="utf-8"))["streams"]["replay"]["group"]
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "group.id": group, "enable.auto.commit": False})
    partitions = list(consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    tps = [TopicPartition(TOPIC, p) for p in partitions]

    def positions() -> dict[int, tuple[int, int]]:
        found = {}
        for tp in consumer.committed(tps, timeout=10):
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            found[tp.partition] = (max(tp.offset, low), high)
        return found

    start = positions()
    backlog = {p: high - pos for p, (pos, high) in start.items()}
    print(f"밀린 메시지 {sum(backlog.values())}건, 파티션별 {backlog}", flush=True)
    if not sum(backlog.values()):
        raise SystemExit("밀린 메시지가 없습니다. replay_trades로 먼저 넣으세요")
    deadline = time.monotonic() + 300
    while any(pos < high for pos, high in positions().values()):
        if time.monotonic() > deadline:
            raise SystemExit("5분 안에 끝나지 않음")
        time.sleep(0.5)

    where = " or ".join(f"(kafka_partition = {p} and kafka_offset between {pos} and {high - 1})" for p, (pos, high) in start.items())
    with warehouse_connect() as conn:
        rows = conn.execute(
            f"select kafka_partition, count(*), count(distinct kafka_offset), min(loaded_at), max(loaded_at) from {TABLE} where {where} group by 1 order by 1"
        ).fetchall()
    first, last = min(r[3] for r in rows), max(r[4] for r in rows)
    total, unique = sum(r[1] for r in rows), sum(r[2] for r in rows)
    seconds = max((last - first).total_seconds(), 0.001)
    print(f"저장 {total}건 (중복 {total - unique}, 빠짐 {sum(backlog.values()) - unique}), {seconds:.1f}초 → 초당 {total / seconds:.0f}건")
    for p, count, _, _, done in rows:
        print(f"  파티션 {p}: {count}건, {(done - first).total_seconds():.1f}초에 끝남")


if __name__ == "__main__":
    main()
