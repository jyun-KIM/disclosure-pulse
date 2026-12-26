"""Kafka에 보관된 체결 중 원하는 시간 구간을 파일로 저장한다 (재생 도구의 입력).

상시 저장 프로그램을 따로 두지 않는 이유: Kafka가 이미 7일치를 보관하므로, 실험할 구간만 꺼내면 된다.
파일은 받은 시각 순서의 gzip JSON Lines. 한 줄 = {"ms": 받은 시각, "key": 종목 코드, "value": 원본 메시지}

    python -m tools.export_trades --from "2026-12-23 16:00" --to "2026-12-23 16:10" --out data/sample.jsonl.gz
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import os
from pathlib import Path
from typing import Any, Iterable

from confluent_kafka import OFFSET_END, Consumer, KafkaException, TopicPartition

from tools.kst import KST, parse_kst

TOPIC = "upbit.trade"


def offset_ranges(consumer: Any, start_ms: int, end_ms: int) -> dict[int, tuple[int, int]]:
    """파티션별 [시작 위치, 끝 위치). 끝 시각 이후 메시지가 아직 없으면 지금의 마지막까지."""
    partitions = sorted(consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    found = {}
    for ms in (start_ms, end_ms):
        for tp in consumer.offsets_for_times([TopicPartition(TOPIC, p, ms) for p in partitions], timeout=10):
            if tp.error:
                raise KafkaException(tp.error)
            high = consumer.get_watermark_offsets(TopicPartition(TOPIC, tp.partition), timeout=10)[1]
            found[tp.partition, ms] = high if tp.offset == OFFSET_END or tp.offset < 0 else tp.offset
    return {p: (found[p, start_ms], found[p, end_ms]) for p in partitions}


def read_range(consumer: Any, ranges: dict[int, tuple[int, int]]) -> list[tuple[int, int, int, str, str]]:
    left = {p: end for p, (start, end) in ranges.items() if end > start}
    consumer.assign([TopicPartition(TOPIC, p, ranges[p][0]) for p in left])
    rows = []
    while left:
        msg = consumer.poll(10)
        if msg is None:
            raise TimeoutError(f"10초 동안 메시지가 오지 않음. 남은 파티션: {sorted(left)}")
        if msg.error():
            raise KafkaException(msg.error())
        partition, offset = msg.partition(), msg.offset()
        if partition not in left:
            continue
        if offset < left[partition]:
            rows.append((msg.timestamp()[1], partition, offset, msg.key().decode(), msg.value().decode()))
        if offset >= left[partition] - 1:
            del left[partition]
    return sorted(rows, key=lambda r: r[:3])


def write_file(path: Path, rows: Iterable[tuple[int, int, int, str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".part")  # 중간에 죽어도 불완전한 파일이 정상 이름으로 남지 않게
    with gzip.open(partial, "wt", encoding="utf-8") as f:
        for ms, _, _, key, value in rows:
            f.write(json.dumps({"ms": ms, "key": key, "value": value}, ensure_ascii=False) + "\n")
    partial.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka의 체결을 파일로 저장")
    parser.add_argument("--from", dest="start", type=parse_kst, required=True, help="시작 (KST, 포함)")
    parser.add_argument("--to", dest="end", type=parse_kst, required=True, help="끝 (KST, 미포함)")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("--from은 --to보다 앞이어야 합니다")
    if args.end > dt.datetime.now(tz=KST):
        parser.error("--to가 미래입니다. 구간이 덜 찬 파일이 만들어지는 것을 막습니다")
    if args.out.exists():
        parser.error(f"이미 있는 파일: {args.out}")

    # 그룹에 참여하지 않고(assign) 위치도 기록하지 않아 실제 컨슈머에 영향이 없다
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "group.id": "upbit-export", "enable.auto.commit": False,
    })
    try:
        ranges = offset_ranges(consumer, *(int(t.timestamp() * 1000) for t in (args.start, args.end)))
        rows = read_range(consumer, ranges)
    finally:
        consumer.close()
    expected = sum(end - start for start, end in ranges.values())
    if len(rows) != expected:
        raise SystemExit(f"건수가 다름: Kafka {expected}건, 읽은 것 {len(rows)}건. 저장하지 않음")
    if not rows:
        raise SystemExit("이 구간에는 체결이 없습니다")
    write_file(args.out, rows)
    print(f"저장 {len(rows)}건, {args.out.stat().st_size / 1024:.0f}KB → {args.out}")


if __name__ == "__main__":
    main()
