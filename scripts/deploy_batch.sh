#!/usr/bin/env bash
# 클라우드 일 배치 이미지를 빌드해 올리고 Cloud Run Job을 만들거나 갱신한다. 여러 번 실행해도 된다.
#
#   scripts/deploy_batch.sh                # 키 4개가 모두 등록돼 있어야 한다
#   scripts/deploy_batch.sh --no-secrets   # 키 없이 배포 (dbt와 빈 날 점검만 시험할 때)
#
# gcloud 기본 설정에 기대지 않도록 프로젝트와 리전을 명령마다 적는다.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT="${BQ_PROJECT:-disclosure-pulse}"
REGION=asia-northeast3
JOB=daily-batch
IMAGE="$REGION-docker.pkg.dev/$PROJECT/batch/$JOB"
TAG="$(date +%Y%m%d-%H%M%S)-$(git rev-parse --short HEAD)"

# 환경변수=비밀 이름. 값은 실행할 때 Cloud Run이 Secret Manager에서 넣어 준다
SECRETS=(
  DART_API_KEY=dart-api-key
  DATA_GO_KR_SERVICE_KEY=data-go-kr-service-key
  SLACK_WEBHOOK_URL=slack-webhook-url
  HEALTHCHECKS_PING_URL=healthchecks-ping-url
)

if [ "${1:-}" = "--no-secrets" ]; then
  secret_flags=(--clear-secrets)
else
  joined=""
  for pair in "${SECRETS[@]}"; do
    name="${pair#*=}"
    if [ -z "$(gcloud secrets versions list "$name" --project "$PROJECT" --filter=state=ENABLED --limit=1 --format='value(name)')" ]; then
      echo "비밀 $name에 값이 없습니다. README의 \"클라우드 일 배치\"를 보고 먼저 등록하세요." >&2
      exit 1
    fi
    joined+="${joined:+,}$pair:latest"
  done
  secret_flags=(--set-secrets "$joined")
fi

# 로그인 토큰은 이 저장소 주소에만 쓴다. 노트북의 전역 Docker 설정에 인증 도우미를 추가하지 않는다
gcloud auth print-access-token | docker login -u oauth2accesstoken --password-stdin "https://$REGION-docker.pkg.dev" >/dev/null

# Cloud Run은 amd64. provenance를 끄면 이미지 하나가 저장소의 버전 하나가 되어 "최근 1개만 보관"이 그대로 맞는다
docker buildx build --platform linux/amd64 --provenance=false -f cloud/Dockerfile -t "$IMAGE:$TAG" --push .

# 재시도는 코드가 한다(소스별 간격). Cloud Run의 재시도까지 켜면 같은 실패로 처음부터 다시 돈다 → 0
# 시간 제한 3시간 50분: 시세 공개가 늦을 때의 최대 대기(30분 × 6회) + dbt
gcloud run jobs deploy "$JOB" --project "$PROJECT" --region "$REGION" --image "$IMAGE:$TAG" \
  --service-account "$JOB@$PROJECT.iam.gserviceaccount.com" \
  --set-env-vars "BQ_PROJECT=$PROJECT,GOOGLE_CLOUD_PROJECT=$PROJECT" \
  --cpu 1 --memory 1Gi --tasks 1 --max-retries 0 --task-timeout 230m "${secret_flags[@]}"
