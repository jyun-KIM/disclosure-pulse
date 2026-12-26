"""스트리밍 점검: 처리량·밀린 건수·중복·거부를 재고 이상을 판정한다.

프로듀서와 컨슈머 **바깥에서** 돈다. 죽은 프로세스는 자기가 죽었다고 알릴 수 없기 때문이다.
프로듀서가 끊겼든 통째로 죽었든, 밖에서 보면 "Kafka에 새 체결이 들어오지 않는다"는 똑같은 현상으로 잡힌다.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable

PROBLEM_TEXT = {
    "kafka_down": "Kafka에 접속할 수 없음",
    "producer_stalled": "새 체결이 들어오지 않음 (프로듀서 종료·연결 끊김 의심)",
    "consumer_stalled": "밀린 체결이 있는데 하나도 저장하지 않음 (컨슈머 종료·DB 중단 의심)",
    "consumer_lagging": "저장은 되지만 많이 밀려 있음 (처리량 부족 의심)",
    "rejected": "저장할 수 없는 메시지가 있음 (raw.upbit_rejected 확인)",
}


@dataclass
class Offsets:
    end: int  # 파티션별 "다음에 들어올 위치"의 합
    lag: int  # 끝 위치 - 컨슈머 그룹이 읽었다고 기록한 위치

    @property
    def saved(self) -> int:
        return self.end - self.lag


@dataclass
class Measure:
    seconds: float
    first: Offsets | None
    last: Offsets | None
    loaded: int = 0
    dup_reread: int = 0
    dup_resent: int = 0
    rejected: int = 0
    problems: list[str] = field(default_factory=list)

    @property
    def produced(self) -> int | None:
        return self.last.end - self.first.end if self.first and self.last else None


def read_offsets(consumer: Any, topic: str) -> Offsets:
    """그룹에 참여하지 않고 위치만 읽는다 → 실제 컨슈머의 파티션 배정에 영향이 없다."""
    from confluent_kafka import KafkaException, TopicPartition

    metadata = consumer.list_topics(topic, timeout=10).topics[topic]
    if metadata.error:
        raise KafkaException(metadata.error)
    end = lag = 0
    for tp in consumer.committed([TopicPartition(topic, p) for p in metadata.partitions], timeout=10):
        if tp.error:
            raise KafkaException(tp.error)
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        end += high
        lag += high - max(tp.offset, low)  # 기록이 없으면 음수로 온다 → 보관된 처음부터 밀린 것
    return Offsets(end, lag)


def watch(read: Callable[[], Offsets], seconds: float, sleep=time.sleep, monotonic=time.monotonic) -> Measure:
    """seconds 동안 간격을 두고 두 번 읽는다. Kafka에 접속하지 못하면 값 없이 돌려준다."""
    started = monotonic()

    def try_read() -> Offsets | None:
        try:
            return read()
        except Exception as e:  # noqa: BLE001 - 접속 실패 자체가 점검 결과다
            if type(e).__name__ != "KafkaException":
                raise
            return None

    first = try_read()
    if first is None:
        return Measure(monotonic() - started, None, None)
    sleep(seconds)
    return Measure(monotonic() - started, first, try_read())


def judge(m: Measure, lag_threshold: int) -> list[str]:
    problems = []
    if m.first is None or m.last is None:
        problems.append("kafka_down")
    else:
        if m.produced == 0:
            problems.append("producer_stalled")
        # 밀린 건수만 보면 거래가 뜸한 시간에는 컨슈머가 죽어도 한참 기준을 넘지 않는다 (4-2 실험에서 6분 동안 못 잡음)
        # → 읽은 위치가 앞으로 가는지를 먼저 본다
        if m.first.lag > 0 and m.last.saved <= m.first.saved:
            problems.append("consumer_stalled")
        # 처음과 끝에 모두 밀려 있어야 한다: 재시작 직후 잠깐 밀렸다가 따라잡는 것은 정상
        elif min(m.first.lag, m.last.lag) > lag_threshold:
            problems.append("consumer_lagging")
    if m.rejected:
        problems.append("rejected")
    return problems


def fill_db_counts(conn: Any, m: Measure) -> None:
    """직전 점검 이후 저장된 행과 중복. 중복은 지금까지 저장된 전체와 비교한다."""
    since = conn.execute(
        "select coalesce(max(measured_at), now() - interval '10 minutes') from raw.streaming_metric"
    ).fetchone()[0]
    m.loaded, m.dup_reread, m.dup_resent = conn.execute(
        """
        select count(*),
               count(*) filter (where reread),
               count(*) filter (where resent and not reread)
        from (
            select exists (select 1 from raw.upbit_trade o
                           where o.code = n.code and o.sequential_id = n.sequential_id and o.ctid <> n.ctid
                             and (o.kafka_partition, o.kafka_offset) = (n.kafka_partition, n.kafka_offset)
                             and (o.loaded_at, o.ctid) < (n.loaded_at, n.ctid)) as reread,
                   exists (select 1 from raw.upbit_trade o
                           where o.code = n.code and o.sequential_id = n.sequential_id
                             and (o.loaded_at, o.kafka_offset) < (n.loaded_at, n.kafka_offset)) as resent
            from raw.upbit_trade n where n.loaded_at > %s
        ) t
        """,
        (since,),
    ).fetchone()
    m.rejected = conn.execute("select count(*) from raw.upbit_rejected where loaded_at > %s", (since,)).fetchone()[0]


def save(conn: Any, m: Measure) -> list[str]:
    """기록하고 직전 점검의 이상 목록을 돌려준다 (알림을 바뀔 때만 보내기 위해)."""
    row = conn.execute("select problems from raw.streaming_metric order by measured_at desc limit 1").fetchone()
    per_sec = m.produced / m.seconds if m.produced is not None and m.seconds else None
    conn.execute(
        "insert into raw.streaming_metric (watch_seconds, produced, produced_per_sec, lag_start, lag_end,"
        " loaded, dup_reread, dup_resent, rejected, problems) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            round(m.seconds, 1), m.produced, per_sec, m.first and m.first.lag, m.last and m.last.lag,
            m.loaded, m.dup_reread, m.dup_resent, m.rejected, m.problems,
        ),
    )
    return row[0] if row else []


def alert_text(before: list[str], m: Measure) -> str | None:
    """상태가 바뀔 때만 알린다. 10분마다 같은 알림이 오면 결국 무시하게 된다."""
    # rejected는 이어지는 상태가 아니라 그때 일어난 일이다 → 생길 때마다 알리고 "해소"는 알리지 않는다
    started = [p for p in m.problems if p not in before or p == "rejected"]
    ended = [p for p in before if p not in m.problems and p != "rejected"]
    if not started and not ended:
        return None
    lines = [":red_circle: *스트리밍 이상*" if started else ":large_green_circle: *스트리밍 복구*"]
    lines += [f"• 발생: {PROBLEM_TEXT[p]}" for p in started]
    lines += [f"• 해소: {PROBLEM_TEXT[p]}" for p in ended]
    lines += [f"• 계속: {PROBLEM_TEXT[p]}" for p in m.problems if p not in started]
    if m.last:
        lines.append(f"• {m.seconds:.0f}초 동안 새 체결 {m.produced}건, 밀린 건수 {m.last.lag}건")
    return "\n".join(lines)


def run(conn: Any, config: dict[str, Any], servers: str) -> tuple[Measure, str | None]:
    from confluent_kafka import Consumer

    from streaming.common import apply_ddl

    apply_ddl(conn, "04_*.sql")
    consumer = Consumer({
        "bootstrap.servers": servers, "group.id": config["group"], "enable.auto.commit": False, "log_level": 2,
    })
    try:
        m = watch(lambda: read_offsets(consumer, config["trade_topic"]), config["watch_seconds"])
    finally:
        consumer.close()
    fill_db_counts(conn, m)
    m.problems = judge(m, config["lag_threshold"])
    return m, alert_text(save(conn, m), m)
