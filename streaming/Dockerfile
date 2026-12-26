# 상시 실행 스트리밍 프로그램용 이미지. 빌드 컨텍스트는 레포 루트.
FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY streaming/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY streaming /app/streaming
COPY tools /app/tools
# 호스트 파일 권한이 제한돼 있어도(600) 일반 사용자가 읽을 수 있게
RUN chmod -R a+rX /app && useradd --system app
USER app
