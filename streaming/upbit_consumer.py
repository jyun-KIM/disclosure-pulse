"""Kafka → Postgres raw.

순서가 핵심이다: ① DB에 저장하고 커밋 → ② Kafka에 "여기까지 읽음"을 기록.
①과 ② 사이에 죽으면 다시 읽어 중복이 생기지만 유실은 없다(at-least-once). 중복은 staging이 체결 번호로 제거한다.
반대 순서면 그 사이에 죽었을 때 저장되지 않은 메시지를 읽은 것으로 처리해 유실된다.

여러 대를 띄우면 같은 컨슈머 그룹이라 파티션을 나눠 읽는다 (최대 6대).
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import signal
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

import psycopg
import yaml
from confluent_kafka import Consumer, KafkaException, TopicPartition
from psycopg import sql

from streaming.common import CONSUMER_CONFIG, apply_ddl, warehouse_connect

log = logging.getLogger("upbit_consumer")

HEARTBEAT_PATH = Path("/tmp/upbit_consumer.heartbeat")

COLUMNS = ("payload", "kafka_partition", "kafka_offset", "received_at")


def to_row(msg: Any) -> tuple[str, int, int, dt.datetime]:
    received_at = dt.datetime.fromtimestamp(msg.timestamp()[1] / 1000, tz=dt.timezone.utc)
    return msg.value().decode("utf-8"), msg.partition(), msg.offset(), received_at


class RawWriter:
    """메시지 묶음을 토픽별 테이블에 한 트랜잭션으로 저장한다."""

    def __init__(self, connect: Callable[[], psycopg.Connection], tables: dict[str, str]):
        self.connect = connect
        self.tables = {topic: sql.Identifier(*name.split(".")) for topic, name in tables.items()}
        self.conn: psycopg.Connection | None = None
        self.rejected = 0

    def write(self, batch: list[Any]) -> None:
        if self.conn is None or self.conn.closed:
            self.conn = self.connect()
            apply_ddl(self.conn)
        try:
            self._copy(batch)
        except (psycopg.DataError, psycopg.IntegrityError, UnicodeDecodeError) as e:
            # 묶음 전체가 취소됐다. 1건씩 다시 넣어 문제 메시지만 골라낸다.
            log.warning("묶음 저장 거부, 1건씩 다시 저장: %s", str(e).splitlines()[0])
            self._one_by_one(batch)

    def _copy(self, batch: list[Any]) -> None:
        by_topic: dict[str, list[Any]] = {}
        for msg in batch:
            by_topic.setdefault(msg.topic(), []).append(msg)
        with self.conn.transaction(), self.conn.cursor() as cur:
            for topic, messages in by_topic.items():
                with cur.copy(self._statement("copy {} ({}) from stdin", topic)) as copy:
                    for msg in messages:
                        copy.write_row(to_row(msg))

    def _one_by_one(self, batch: list[Any]) -> None:
        with self.conn.transaction():
            for msg in batch:
                try:
                    with self.conn.transaction():  # 안쪽은 세이브포인트: 이 1건만 취소된다
                        self.conn.execute(
                            self._statement("insert into {} ({}) values (%s, %s, %s, %s)", msg.topic()), to_row(msg)
                        )
                except (psycopg.DataError, psycopg.IntegrityError, UnicodeDecodeError) as e:
                    self.rejected += 1
                    self.conn.execute(
                        "insert into raw.upbit_rejected (kafka_topic, kafka_partition, kafka_offset, value, error)"
                        " values (%s, %s, %s, %s, %s)",
                        (msg.topic(), msg.partition(), msg.offset(), msg.value(), str(e).splitlines()[0]),
                    )

    def _statement(self, template: str, topic: str) -> sql.Composed:
        return sql.SQL(template).format(self.tables[topic], sql.SQL(", ").join(map(sql.Identifier, COLUMNS)))

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


def next_offsets(batch: list[Any]) -> list[TopicPartition]:
    """파티션별로 "다음에 읽을 위치" = 저장한 마지막 위치 + 1."""
    last: dict[tuple[str, int], int] = {}
    for msg in batch:
        key = (msg.topic(), msg.partition())
        last[key] = max(last.get(key, -1), msg.offset())
    return [TopicPartition(topic, partition, offset + 1) for (topic, partition), offset in last.items()]


class UpbitConsumer:
    def __init__(self, config: dict[str, Any], consumer: Any, writer: Any, heartbeat_path: Path = HEARTBEAT_PATH):
        self.config = config
        self.consumer = consumer
        self.writer = writer
        self.heartbeat_path = heartbeat_path
        self.stop = threading.Event()
        self.saved = 0
        # 어디서 시간을 쓰는지 (초). 병목을 추측하지 않고 재기 위한 것
        self.spent = {"kafka_wait": 0.0, "db_save": 0.0, "offset_commit": 0.0}
        self.next_report = time.monotonic() + config["report_interval_sec"]

    def run(self) -> None:
        try:
            while not self.stop.is_set():
                self.step()
        finally:  # 저장하지 못한 묶음은 "읽음"으로 기록되지 않았으므로 다음 실행이 다시 읽는다
            self.consumer.close()
            self.writer.close()
            log.info("종료: 저장 %d건, 소요 시간 %s", self.saved, self._spent_text())

    def step(self) -> None:
        with self._timed("kafka_wait"):
            batch = self._valid(
                self.consumer.consume(self.config["batch_max_messages"], timeout=self.config["batch_max_seconds"])
            )
        if batch:
            with self._timed("db_save"):
                saved = self._save(batch)
            if saved:
                self.saved += len(batch)
                with self._timed("offset_commit"):
                    self._commit(batch)
        if time.monotonic() >= self.next_report:
            self.next_report = time.monotonic() + self.config["report_interval_sec"]
            self._report()

    @contextmanager
    def _timed(self, name: str) -> Iterator[None]:
        started = time.monotonic()
        try:
            yield
        finally:
            self.spent[name] += time.monotonic() - started

    def _spent_text(self) -> str:
        return ", ".join(f"{name} {seconds:.1f}초" for name, seconds in self.spent.items())

    @staticmethod
    def _valid(messages: list[Any]) -> list[Any]:
        valid = []
        for msg in messages:
            if msg.error() is None:
                valid.append(msg)
            elif msg.error().fatal():
                raise KafkaException(msg.error())
            else:
                log.warning("Kafka: %s", msg.error())
        return valid

    def _save(self, batch: list[Any]) -> bool:
        """DB가 끊기면 묶음을 들고 될 때까지 재시도. 종료 요청으로 그만두면 False."""
        attempt = 0
        while True:
            try:
                self.writer.write(batch)
                if attempt:
                    self.consumer.resume(self.consumer.assignment())
                    log.info("DB 복구, %d건 저장", len(batch))
                return True
            except (psycopg.OperationalError, psycopg.InterfaceError) as e:
                self.writer.close()
                delay = min(self.config["db_backoff_max_sec"], 2.0 ** min(attempt, 10))
                attempt += 1
                log.warning("DB 저장 실패 (%s). %.0f초 뒤 재시도 (%d번째)", str(e).splitlines()[0], delay, attempt)
            # 오래 poll하지 않으면 죽은 컨슈머로 판단돼 그룹에서 쫓겨난다. 새 메시지는 받지 않으면서 poll만 계속한다.
            until = time.monotonic() + delay
            while time.monotonic() < until:
                if self.stop.is_set():
                    return False
                self.consumer.pause(self.consumer.assignment())
                msg = self.consumer.poll(0.2)
                if msg is not None:  # 그 사이 파티션이 다시 배정되면 올 수 있다. 버리면 유실이므로 묶음에 더한다.
                    batch.extend(self._valid([msg]))

    def _commit(self, batch: list[Any]) -> None:
        try:
            self.consumer.commit(offsets=next_offsets(batch), asynchronous=False)
        except KafkaException as e:  # 이미 저장했으므로 유실은 없다. 최악의 경우 다시 읽어 중복
            log.warning("읽은 위치 기록 실패 (다시 읽으면 중복): %s", e)

    def _report(self) -> None:
        lag = 0
        assigned = self.consumer.position(self.consumer.assignment())
        for tp in assigned:
            low, high = self.consumer.get_watermark_offsets(tp, cached=True)
            if tp.offset >= 0 and high >= 0:
                lag += max(0, high - tp.offset)
        log.info(
            "누적 저장 %d건 (거부 %d건), 밀린 메시지 %d건, 소요 시간 %s, 담당 파티션 %s",
            self.saved, self.writer.rejected, lag, self._spent_text(), sorted(f"{tp.topic}:{tp.partition}" for tp in assigned),
        )
        # DB 재시도 중에는 여기 오지 않으므로 갱신이 멈추고 컨테이너가 unhealthy가 된다
        self.heartbeat_path.touch()


def make_kafka_consumer(servers: str, stream: dict[str, Any], report_interval: float) -> Consumer:
    logged: dict[int, float] = {}

    def on_error(err: Any) -> None:  # 같은 오류는 보고 주기에 한 번만
        now = time.monotonic()
        if now - logged.get(err.code(), float("-inf")) >= report_interval:
            logged[err.code()] = now
            log.warning("Kafka: %s", err)

    consumer = Consumer({
        "bootstrap.servers": servers,
        "group.id": stream["group"],
        "client.id": "upbit-consumer",
        "enable.auto.commit": False,      # DB 저장과 무관하게 시간마다 자동 기록되면 유실될 수 있다
        "auto.offset.reset": "earliest",  # 기록이 없는 새 그룹은 보관된 처음부터
        # 강제 종료된 컨슈머의 파티션은 이 시간이 지나야 다른 컨슈머에게 넘어간다 (기본값 45초는 복구가 그만큼 늦음)
        "session.timeout.ms": 10_000,
        "error_cb": on_error,
        "log_level": 2,
    })
    consumer.subscribe(
        list(stream["topics"]),
        on_assign=lambda _, tps: log.info("파티션 배정: %s", sorted(f"{t.topic}:{t.partition}" for t in tps)),
        on_revoke=lambda _, tps: log.info("파티션 회수: %d개", len(tps)),
    )
    return consumer


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = yaml.safe_load(CONSUMER_CONFIG.read_text(encoding="utf-8"))
    parser = argparse.ArgumentParser(description="Kafka → Postgres raw")
    parser.add_argument("--stream", choices=config["streams"], default="live")
    parser.add_argument("--batch", type=int, help="묶음 크기 (부하 실험용, 없으면 설정값)")
    args = parser.parse_args()
    stream = config["streams"][args.stream]
    config["batch_max_messages"] = args.batch or config["batch_max_messages"]

    app = UpbitConsumer(
        config,
        make_kafka_consumer(os.environ["KAFKA_BOOTSTRAP_SERVERS"], stream, config["report_interval_sec"]),
        RawWriter(lambda: warehouse_connect("upbit-consumer"), stream["topics"]),
    )
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: app.stop.set())
    app.run()


if __name__ == "__main__":
    main()
