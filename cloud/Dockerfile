# Cloud Run Job "daily-batch"용 이미지. 빌드 컨텍스트는 레포 루트 (scripts/deploy_batch.sh).
# Airflow를 넣지 않는다: 무료 저장 한도(0.5GB)에 맞추고, 하루 몇 분짜리 작업에 스케줄러가 필요 없다.
# 필요한 폴더만 복사한다. 데이터와 .env는 넣지 않는다 (키는 실행할 때 Secret Manager에서 받는다).
FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY cloud/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY ingestion /app/ingestion
COPY dbt /app/dbt
COPY dags/common /app/dags/common
COPY cloud /app/cloud
# 호스트 파일 권한이 제한돼 있어도(600) 일반 사용자가 읽을 수 있게
RUN chmod -R a+rX /app && useradd --system app
USER app
ENTRYPOINT ["python", "-m", "cloud.daily_batch"]
