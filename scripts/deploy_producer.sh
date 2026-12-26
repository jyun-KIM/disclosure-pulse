#!/bin/bash
# 프로듀서를 빈 구간 없이 새 버전으로 바꾼다.
#
#   새 컨테이너를 하나 더 띄움 → 새것이 실시간 체결을 받기 시작한 것(ready)을 확인 → 옛것을 종료
#
# 겹쳐 있는 몇 초 동안은 같은 체결이 두 번 들어온다. 중복은 staging이 체결 번호로 지우지만 유실은 되살리기 어렵다.
# 새것이 제한 시간 안에 받기 시작하지 못하면 새것만 지우고 끝낸다. 옛것은 계속 받고 있으므로 수집은 멈추지 않는다.
#
#   scripts/deploy_producer.sh
set -euo pipefail
cd "$(dirname "$0")/.."
SERVICE=upbit-producer
READY_TIMEOUT_SEC=${READY_TIMEOUT_SEC:-60}

old=$(docker compose ps -q "$SERVICE")
docker compose build --quiet "$SERVICE"
if [ -z "$old" ]; then
  docker compose up -d --no-deps "$SERVICE"
  echo "실행 중인 프로듀서가 없어 새로 띄움"
  exit 0
fi

docker compose up -d --no-deps --no-recreate --scale "$SERVICE=$(($(wc -w <<<"$old") + 1))" "$SERVICE"
new=$(docker compose ps -q "$SERVICE" | grep -vxF "$old")

deadline=$((SECONDS + READY_TIMEOUT_SEC))
until docker logs "$new" 2>&1 | grep -q '"event": "ready"'; do
  if [ "$SECONDS" -ge "$deadline" ] || [ "$(docker inspect -f '{{.State.Running}}' "$new")" != true ]; then
    echo "새 프로듀서가 체결을 받지 못함 → 새것만 제거, 옛것은 그대로 둠" >&2
    docker logs --tail 20 "$new" >&2 || true
    docker rm -f "$new" >/dev/null
    exit 1
  fi
  sleep 0.5
done

# shellcheck disable=SC2086  # 여러 개일 수 있어 일부러 나눈다
docker stop $old >/dev/null && docker rm $old >/dev/null
echo "교체 완료: ${new:0:12}"
