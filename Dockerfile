# 공식 Airflow 이미지에 프로젝트 의존성만 얹은 이미지.
# 버전 업그레이드는 아래 ARG 한 줄만 바꾸고 `docker compose build`.
ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}

# FROM 이후에도 값을 쓰기 위해 다시 선언
ARG AIRFLOW_VERSION

COPY requirements.txt /requirements.txt

# apache-airflow 버전을 함께 고정해야 의존성 설치 중 Airflow가 몰래 업/다운그레이드되지 않는다.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
