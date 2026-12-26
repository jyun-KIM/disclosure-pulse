"""업비트 실시간 체결 → Kafka.

- 받은 메시지를 바이트 그대로 보낸다. 해석·중복 제거는 뒤 단계의 일.
- 메시지 키는 종목 코드, Kafka 타임스탬프는 우리가 받은 시각.
- 유실 가능성이 있는 구간은 이벤트 토픽에 남긴다 (컨테이너 로그는 컨테이너를 다시 만들면 사라짐).
    start : 프로세스 시작
    ready : 이 프로세스가 첫 실시간 체결을 받음. 그 직전 체결부터 여기까지는 못 받았을 수 있음
    gap   : 웹소켓이 끊겨 있던 구간
    loss  : 받았지만 Kafka에 넣지 못한 건수와 구간
    stop  : 정상 종료
- 구간은 두 시각으로 남긴다. *_ms는 이 컴퓨터의 시계, *_exchange_ms는 거래소가 메시지를 보낸 시각.
  맥이 절전에서 깨어난 직후에는 Docker VM의 시계가 최대 몇 시간 늦어, 유실 판정에는 거래소 시각을 쓴다.
"""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import socket
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Callable

import yaml
from confluent_kafka import Producer
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect as ws_connect

from streaming.common import PRODUCER_CONFIG

log = logging.getLogger("upbit_producer")

HEARTBEAT_PATH = Path("/tmp/upbit_producer.heartbeat")


class StreamError(Exception):
    """연결은 살아 있지만 정상 수신이 아니어서 다시 연결해야 하는 상태."""


def subscribe_message(codes: list[str]) -> str:
    # 스냅샷도 받는다: 재연결 직후 종목별 마지막 체결 1건을 알 수 있다. 중복은 체결 번호로 제거된다.
    return json.dumps([{"ticket": str(uuid.uuid4())}, {"type": "trade", "codes": codes}, {"format": "DEFAULT"}])


def backoff_seconds(attempt: int, maximum: float, rand: Callable[[], float] = random.random) -> float:
    """1, 2, 4 … 초. 여러 클라이언트가 동시에 몰리지 않게 50~100% 범위에서 흔든다."""
    return min(maximum, 2.0 ** min(attempt, 10)) * (0.5 + rand() / 2)


def kafka_config(bootstrap_servers: str, cfg: dict[str, Any], on_error: Callable[[Any], None]) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "upbit-producer",
        # 같은 토픽에 쓰는 프로그램은 모두 같은 방식이어야 종목별 순서가 유지된다
        "partitioner": "murmur2_random",
        # 재시도 때문에 생기는 중복·순서 뒤바뀜을 브로커가 막는다 (acks=all 포함)
        "enable.idempotence": True,
        "linger.ms": 50,
        "compression.type": "lz4",
        "queue.buffering.max.messages": cfg["buffer_max_messages"],
        "queue.buffering.max.kbytes": cfg["buffer_max_kbytes"],
        # 시간으로는 버리지 않는다 (0 = 무제한). 버리는 기준은 위의 메모리 한도 하나뿐.
        "message.timeout.ms": 0,
        # 네트워크가 끊겼다 돌아오면 옛 연결은 죽었는데 오류가 오지 않는다. 기본값(60초)이면 그동안 메모리에만 쌓이고,
        # 그때 프로세스가 죽으면 모두 잃는다 → 10초 동안 응답이 없으면 새로 연결한다 (4-2 실험)
        "socket.timeout.ms": 10_000,
        "error_cb": on_error,
        # 연결 오류는 error_cb로 받아 횟수를 줄여 남긴다. 라이브러리가 같은 내용을 초당 여러 줄 직접 찍지 않게 끈다.
        "log_level": 2,
    }


def span(start: tuple[int, int], end: tuple[int, int]) -> dict[str, int]:
    """구간 [start, end]. 각각 (받은 시각, 거래소 시각)."""
    return {"from_ms": start[0], "to_ms": end[0], "from_exchange_ms": start[1], "to_exchange_ms": end[1]}


class Loss:
    """Kafka에 넣지 못한 체결의 건수와 구간. 이벤트로 내보낼 때까지 모아 둔다."""

    def __init__(self, reason: str):
        self.reason = reason
        self.lost: list[tuple[int, int]] = []  # (받은 시각, 거래소 시각)의 최소·최대만 남긴다
        self.count = 0

    def add(self, received_ms: int, exchange_ms: int) -> None:
        both = [*self.lost, (received_ms, exchange_ms)]
        self.lost = [tuple(map(min, zip(*both))), tuple(map(max, zip(*both)))]
        self.count += 1

    def take(self) -> dict[str, Any] | None:
        if not self.count:
            return None
        event = {"reason": self.reason, "count": self.count, **span(*self.lost)}
        self.lost, self.count = [], 0
        return event


class UpbitProducer:
    def __init__(
        self,
        config: dict[str, Any],
        make_kafka: Callable[[Callable[[Any], None]], Any],
        connect: Callable[..., Any] = ws_connect,
        now_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        monotonic: Callable[[], float] = time.monotonic,
        heartbeat_path: Path = HEARTBEAT_PATH,
    ):
        self.ws_cfg = config["websocket"]
        self.kafka_cfg = config["kafka"]
        self.report_interval = config["report_interval_sec"]
        self.connect = connect
        self.now_ms = now_ms
        self.monotonic = monotonic
        self.heartbeat_path = heartbeat_path
        self.stop = threading.Event()
        self.fatal: Any = None
        self.received = self.delivered = 0
        self.queue_full = Loss("buffer_full")
        self.undelivered = Loss("delivery_failed")
        self.pending_events: deque[bytes] = deque()
        self.last_received_ms: int | None = None
        # 마지막 실시간 체결의 (받은 시각, 거래소 시각). 스냅샷은 시각이 과거라 구간 계산에 쓰지 않는다
        self.last_live: tuple[int, int] | None = None
        self.gap_reason: str | None = None
        self.instance = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"  # 겹쳐 띄울 때 어느 프로세스의 기록인지 구분
        self.attempt = 0
        self.next_report = monotonic() + self.report_interval
        self.kafka_error_logged: dict[int, float] = {}
        self.kafka = make_kafka(self._on_kafka_error)

    # ---------- 실행 ----------

    def run(self) -> int:
        self._event("start", instance=self.instance, codes=self.ws_cfg["codes"])
        while not self.stop.is_set():
            try:
                self._stream()
            except (WebSocketException, OSError, StreamError) as e:
                self._disconnected(f"{type(e).__name__}: {e}")
        return self._shutdown()

    def _stream(self) -> None:
        cfg = self.ws_cfg
        with self.connect(
            cfg["url"],
            open_timeout=cfg["open_timeout_sec"],
            ping_interval=cfg["ping_interval_sec"],
            ping_timeout=cfg["ping_timeout_sec"],
            close_timeout=2,
        ) as ws:
            ws.send(subscribe_message(cfg["codes"]))
            log.info("연결됨: %d종목 구독", len(cfg["codes"]))
            connected = last_message = self.monotonic()
            waiting = set(cfg["codes"])
            while not self.stop.is_set():
                try:
                    raw = ws.recv(timeout=1)
                except TimeoutError:
                    raw = None
                now = self.monotonic()
                if raw is not None:
                    code = self._handle(raw)
                    if code:
                        waiting.discard(code)
                        last_message = now
                if waiting and now - connected > cfg["missing_code_after_sec"]:
                    log.warning("구독했지만 메시지가 없는 종목 (코드 오류·상장폐지 의심): %s", sorted(waiting))
                    waiting = set()
                if now - last_message > cfg["idle_timeout_sec"]:
                    raise StreamError(f"{cfg['idle_timeout_sec']}초 동안 체결 없음")
                self._tick()

    def _disconnected(self, reason: str) -> None:
        # 한 번 끊긴 뒤 재연결이 여러 번 실패해도 구간은 하나. 처음 원인을 남긴다.
        if self.last_live is not None and self.gap_reason is None:
            self.gap_reason = reason
        delay = backoff_seconds(self.attempt, self.ws_cfg["backoff_max_sec"])
        self.attempt += 1
        log.warning("연결 끊김 (%s). %.1f초 뒤 재연결 (%d번째)", reason, delay, self.attempt)
        until = self.monotonic() + delay
        while not self.stop.is_set() and self.monotonic() < until:
            self._tick()
            self.stop.wait(0.2)

    # ---------- 수신 ----------

    def _handle(self, raw: bytes | str) -> str | None:
        """체결 1건을 Kafka로 보내고 종목 코드를 돌려준다. 체결이 아니면 None."""
        received_ms = self.now_ms()
        value = raw.encode() if isinstance(raw, str) else raw
        try:
            message = json.loads(value)
        except ValueError as e:
            raise StreamError(f"JSON이 아닌 메시지: {value[:200]!r}") from e
        if "error" in message:
            raise StreamError(f"업비트 오류 응답: {message['error']}")
        if message.get("type") != "trade" or not message.get("code"):
            log.warning("체결이 아닌 메시지 무시: %r", value[:200])
            return None

        exchange_ms = int(message.get("timestamp") or received_ms)
        if message.get("stream_type") != "SNAPSHOT":
            self._mark_live((received_ms, exchange_ms))
        self.attempt = 0
        self.last_received_ms = received_ms
        self.received += 1
        try:
            self.kafka.produce(
                self.kafka_cfg["trade_topic"],
                value=value,
                key=message["code"],
                timestamp=received_ms,
                on_delivery=self._on_trade_delivery,
            )
        except BufferError:
            self.queue_full.add(received_ms, exchange_ms)
        return message["code"]

    def _mark_live(self, now: tuple[int, int]) -> None:
        """실시간 체결을 받을 때마다: 그 앞이 비어 있었으면 구간을 남긴다."""
        if self.last_live is None:
            self._event("ready", instance=self.instance, first_ms=now[0], first_exchange_ms=now[1])
            self.gap_reason = None
        else:
            reason = self.gap_reason
            # 연결은 안 끊겼는데 거래소 시각이 크게 건너뜀 (절전에서 깨어났는데 연결이 살아 있던 경우 등)
            if reason is None and now[1] - self.last_live[1] > self.ws_cfg["silence_sec"] * 1000:
                reason = "silence"
            if reason is not None:
                self._event("gap", reason=reason, **span(self.last_live, now))
                self.gap_reason = None
        # 종목별로 순서가 조금 뒤바뀌어 올 수 있으므로 거래소 시각은 뒤로 가지 않게
        self.last_live = (now[0], max(now[1], self.last_live[1]) if self.last_live else now[1])

    # ---------- Kafka ----------

    def _on_trade_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.undelivered.add(msg.timestamp()[1], int(json.loads(msg.value()).get("timestamp") or msg.timestamp()[1]))

    def _on_event_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            log.error("이벤트 전송 실패, 다시 시도: %s", err)
            self.pending_events.append(msg.value())

    def _on_kafka_error(self, err: Any) -> None:
        # Kafka가 멈추면 재시도마다 같은 오류가 온다 → 종류별로 보고 주기에 한 번만 남긴다
        now = self.monotonic()
        if now - self.kafka_error_logged.get(err.code(), float("-inf")) >= self.report_interval:
            self.kafka_error_logged[err.code()] = now
            log.warning("Kafka: %s", err)
        if err.fatal():  # 라이브러리가 스스로 회복할 수 없는 오류 → 프로세스를 끝내고 Docker가 다시 시작
            self.fatal = err
            self.stop.set()

    def _event(self, kind: str, **fields: Any) -> None:
        event = {"event": kind, "at_ms": self.now_ms(), **fields}
        body = json.dumps(event, ensure_ascii=False)
        log.info("이벤트 %s", body)
        self.pending_events.append(body.encode())
        self._send_events()

    def _send_events(self) -> None:
        while self.pending_events:
            try:
                self.kafka.produce(
                    self.kafka_cfg["event_topic"], value=self.pending_events[0], on_delivery=self._on_event_delivery
                )
            except BufferError:  # 버퍼가 비면 다음 _tick에서 보낸다
                return
            self.pending_events.popleft()

    def _tick(self) -> None:
        self.kafka.poll(0)
        self._send_events()
        if self.monotonic() >= self.next_report:
            self.next_report = self.monotonic() + self.report_interval
            self._report()

    def _report(self) -> None:
        for loss in (self.queue_full, self.undelivered):
            if event := loss.take():
                self._event("loss", **event)
        log.info("누적 수신 %d건, 전송 완료 %d건, 대기 %d건", self.received, self.delivered, len(self.kafka))
        # 최근에 체결을 받았을 때만 갱신 → 컨테이너 healthcheck가 이 파일의 시각을 본다
        if self.last_received_ms and self.now_ms() - self.last_received_ms < self.report_interval * 1000:
            self.heartbeat_path.touch()

    def _shutdown(self) -> int:
        self._report()
        self._event("stop", instance=self.instance)
        left = self.kafka.flush(self.kafka_cfg["flush_timeout_sec"])
        log.info("종료: 수신 %d건, 전송 완료 %d건", self.received, self.delivered)
        if left or self.undelivered.count:
            log.error("종료까지 Kafka에 넣지 못함: 대기 %d건, 실패 %d건", left, self.undelivered.count)
        if self.fatal is not None:
            log.error("Kafka 치명적 오류로 종료: %s", self.fatal)
        return 1 if self.fatal is not None or left else 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # 끊길 때 라이브러리가 찍는 긴 오류 추적은 끈다. 원인은 "연결 끊김" 로그와 gap 이벤트에 남는다.
    logging.getLogger("websockets").setLevel(logging.CRITICAL)
    config = yaml.safe_load(PRODUCER_CONFIG.read_text(encoding="utf-8"))
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    producer = UpbitProducer(config, lambda on_error: Producer(kafka_config(servers, config["kafka"], on_error)))
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: producer.stop.set())
    return producer.run()


if __name__ == "__main__":
    raise SystemExit(main())
