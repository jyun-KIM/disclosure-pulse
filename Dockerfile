# 공식 Airflow 이미지에 프로젝트 의존성만 얹은 이미지.
# 버전 업그레이드는 아래 ARG 한 줄만 바꾸고 `docker compose build`.
ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}

# FROM 이후에도 값을 쓰기 위해 다시 선언
ARG AIRFLOW_VERSION

COPY requirements.txt /requirements.txt

# apache-airflow 버전을 함께 고정해야 의존성 설치 중 Airflow가 몰래 업/다운그레이드되지 않는다.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# dbt는 별도 가상환경에 설치한다. Airflow와 dbt가 같은 라이브러리를 다른 버전으로 요구해도
# 서로의 업그레이드를 막지 않게. Airflow 태스크는 /opt/dbt-venv/bin/dbt를 직접 실행한다.
COPY requirements-dbt.txt /requirements-dbt.txt
USER root
RUN mkdir -p /opt/dbt-venv && chown airflow:0 /opt/dbt-venv
USER airflow
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /requirements-dbt.txt
