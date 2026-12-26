#!/bin/bash
# 컨슈머가 밀린 메시지를 얼마나 빨리 저장하는지 잰다. 재생 전용 토픽·테이블만 쓴다.
#   scripts/load_test.sh <체결 파일> <컨슈머 수> <묶음 크기> [데이터 배수=10] [replay_trades 추가 옵션]
#   예) scripts/load_test.sh data/stage4.jsonl.gz 3 2000
# 순서: 컨슈머가 꺼진 상태에서 재생 토픽에 가득 넣음 → 측정 시작 → 컨슈머 N대를 띄움 → 다 저장하면 결과 출력
# 끝나면 이번에 넣은 행과 실험 컨테이너만 지운다.
set -euo pipefail
cd "$(dirname "$0")/.."
FILE=$1 CONSUMERS=$2 BATCH=$3 REPEAT=${4:-10}
EXTRA=("${@:5}")
names=$(seq -f 'load-test-%g' "$CONSUMERS")
sql() { docker compose exec -T warehouse-db sh -c 'psql -qAt -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<<"$1"; }

started=$(sql "select now()")
docker compose run --rm -T tools python -m tools.replay_trades --file "$FILE" --speed max --repeat "$REPEAT" ${EXTRA[@]+"${EXTRA[@]}"} 2>/dev/null
result=$(mktemp)
docker compose run --rm -T tools python -m tools.drain_test >"$result" 2>/dev/null &
measure=$!
until grep -q '밀린 메시지' "$result"; do sleep 0.3; kill -0 $measure || break; done
starting=()
for name in $names; do
  docker compose run -d --name "$name" tools python -m streaming.upbit_consumer --stream replay --batch "$BATCH" >/dev/null 2>&1 &
  starting+=($!)
done
wait "${starting[@]}"
wait $measure || true
cat "$result"; rm "$result"
# shellcheck disable=SC2086  # 이름 여러 개를 일부러 나눈다
docker stop $names >/dev/null
for name in $names; do docker logs "$name" 2>&1 | grep -o '종료: .*' || true; done
# shellcheck disable=SC2086
docker rm $names >/dev/null
sql "delete from raw.upbit_trade_replay where loaded_at >= '$started'; vacuum analyze raw.upbit_trade_replay"
