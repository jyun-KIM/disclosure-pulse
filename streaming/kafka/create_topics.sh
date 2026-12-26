#!/bin/bash
# 토픽 정의 (코드로 관리). kafka-init 컨테이너가 `docker compose up` 때마다 실행한다.
# 여러 번 실행해도 결과가 같다: 없으면 만들고, 있으면 설정만 다시 맞춘다.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:?}"
BIN=/opt/kafka/bin

# 삭제는 파일(세그먼트) 단위라, 파일이 작아야 보관 크기 상한이 제때 적용된다
SEGMENT_BYTES=134217728

# ensure_topic <이름> <파티션 수> <보관 기간 ms> <파티션당 보관 크기 bytes>
# 기간과 크기 중 먼저 닿는 쪽부터 오래된 것을 지운다.
ensure_topic() {
  local topic="$1" partitions="$2" retention_ms="$3" retention_bytes="$4" description

  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1

  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$topic" \
    --add-config "retention.ms=$retention_ms,retention.bytes=$retention_bytes,segment.bytes=$SEGMENT_BYTES"

  description="$("$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic")"
  echo "$description"
  if ! grep -qE "PartitionCount: ${partitions}([^0-9]|$)" <<<"$description"; then
    echo "오류: $topic 의 파티션 수가 정의($partitions)와 다릅니다." >&2
    exit 1
  fi
}

# 체결. 메시지 키는 종목 코드(KRW-BTC). 파티션 수를 바꾸면 같은 종목이 다른 파티션으로 가
# 종목별 순서가 깨지므로 처음에 정하고 바꾸지 않는다. 컨슈머는 최대 6대까지 나눠 읽는다.
# 7일(업비트 REST로 되짚어 볼 수 있는 기간) 또는 파티션당 1GB(전체 약 6GB)
ensure_topic upbit.trade 6 604800000 1073741824

# 프로듀서의 시작·끊긴 구간·유실 기록. 양이 적고 전체 순서가 필요해 파티션 1개, 체결보다 길게 30일
ensure_topic upbit.producer-event 1 2592000000 1073741824

# 재생 — 양이 적은 실험용이라 1일만 보관. 파티션 수는 실제 토픽과 같아야 쏠림이 그대로 재현된다
ensure_topic upbit.trade-replay 6 86400000 1073741824
