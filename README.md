# disclosure-pulse

> **공시 유형별로, 공시가 나온 뒤 주가가 어떻게 움직였나?**

DART 공시와 국내 주식 시세를 수집해 위 질문에 답할 수 있는 **믿고 쓸 수 있는 데이터**를 만드는 데이터 파이프라인 프로젝트입니다.
대시보드보다 데이터의 정확성(중복·유실·멱등성)과 그 설계 근거에 초점을 둡니다.

## 목적

- 배치(Airflow + dbt)와 스트리밍(Kafka) 파이프라인을 직접 설계·운영
- 지연·유실·중복 같은 파이프라인 장애를 재현하고 해결 과정을 기록 ([docs/incidents/](docs/incidents/))
- 부하 상황에서 병목을 진단하고 개선 전후를 수치로 비교

## 아키텍처

```mermaid
flowchart LR
    subgraph src[외부 API]
        DART[DART OpenAPI<br/>공시 목록]
        KRX[공공데이터포털<br/>일별 시세]
    end
    subgraph af[Airflow daily_batch · 평일 14:00 KST]
        COL[수집 태스크<br/>날짜별 매핑·재시도]
        DBT[dbt build<br/>모델 + 테스트]
        GAP[빈 날 점검]
    end
    subgraph wh[Postgres warehouse]
        RAW[(raw<br/>JSONB 원본, append-only<br/>+ 수집 배치 기록)]
        STG[(staging 뷰<br/>최신 성공 배치 선택·정제)]
        MART[(mart<br/>유니버스 · 시장 수익률<br/>공시 후 주가 반응)]
    end
    DART --> COL
    KRX --> COL
    COL --> RAW --> STG --> MART
    DBT -.-> STG
    GAP -.-> RAW
    af -. 최종 실패·빈 날 .-> SLACK[Slack 알림]
```

`daily_batch` 태스크 흐름:

```
ensure_raw_tables ─┬─ plan_price_targets ── collect_daily_price[날짜별] ─┬─ dbt_build        (all_done)
                   └─ plan_dart_targets ─── collect_dart_disclosure[날짜별] ┴─ check_collection_gaps (all_done)
모든 태스크 ── fail_run_if_any_task_failed (one_failed → 실행 실패 표시 + 요약 알림 1건)
```

### 설계 이유

| 결정 | 이유 |
|---|---|
| raw는 받은 그대로 쌓고(append-only), 중복 제거는 staging에서 | 원본을 지우지 않아야 문제가 생겼을 때 원인을 추적할 수 있다. 재수집은 새 배치로 쌓이고, staging은 날짜별 "가장 최근에 성공했고 0건이 아닌 배치"만 고른다 |
| 정확성은 DB 제약이 아니라 파이프라인과 dbt 테스트로 보장 | 이전할 BigQuery는 기본키를 강제하지 않는다. 같은 날짜를 다시 받아도 결과가 같은지(멱등성)는 백필 전후 값 비교(8,451건 중 변경 0)와 한 달 재실행 후 mart 해시 비교로 검증했다 |
| 처리 날짜는 현재 시각이 아니라 실행 날짜 기준 | 재실행·백필해도 같은 대상을 받게 하려고. 시세는 D+1 영업일 13시 이후 공개라 대상은 "실행일의 직전 거래일" |
| Airflow는 순서·재시도만, 수집 코드는 `ingestion/`, 변환은 dbt | 수집 로직을 Airflow 없이 pytest로 테스트하고, 무거운 계산은 DB에 맡긴다 |
| 정정공시는 원공시와 잇지 않고 보고서명 접두어로 분류 | 보고서명 짝짓기는 실측 오연결 31%(563건 중 172건)라 기각 |
| 실패는 조용히 넘기지 않음 | 한쪽 수집이 실패해도 성공한 쪽은 반영(`all_done`)하되, 감시 태스크가 실행을 실패로 남기고 알림을 보낸다. 빠진 날짜는 매일 점검한다 |

자세한 정의와 검증 결과는 [docs/data-model.md](docs/data-model.md), 운영 중 겪은 장애와 해결은 [docs/incidents/](docs/incidents/)에 있습니다.

| 구분 | 구성 | 상태 |
|---|---|---|
| 배치 | Airflow `daily_batch`가 평일 14:00 KST에 직전 거래일 시세와 그 사이(주말 포함) DART 공시 수집 (시세는 D+1 영업일 13시 이후 공개) | 일별 시세 ✅ / DART 공시 ✅ / 2024-11 ~ 백필 ✅ |
| 변환 | 수집 뒤 같은 DAG에서 `dbt build` (staging 뷰 + 테스트, mart 테이블) | staging ✅ / mart ✅ |
| 스트리밍 | 업비트 웹소켓 → Kafka → 컨슈머 | 예정 |
| 웨어하우스 | 로컬 Postgres → BigQuery 이전 | 로컬 Postgres |

## 분석 범위와 한계

- **분석 대상은 KOSPI 200 근사**입니다. 공식 구성종목은 KRX 로그인이 필요해 자동화할 수 없어, 5·11월 마지막 거래일 시가총액 상위 200개 보통주로 근사합니다. 수집·계산은 KOSPI 전체에 하고 `in_universe`로 거릅니다.
- **DART 공시에는 접수 시각이 없어** 공시 전 거래일 종가를 기준으로 1일(→ 다음 거래일 종가)·5일 수익률을 잽니다. 장중·장후 공시 반응을 모두 담는 대신 창이 하루 깁니다.
- **시장 수익률은 KOSPI 지수 근사**(수집한 전 종목 시가총액 가중)입니다.
- **초과 수익률에는 규모 효과가 섞여 있습니다.** 소형주·대형주 중 어느 쪽이 강했는지에 따라 방향이 바뀌므로(2년간 구간별로 반대), 공시 유형 비교는 중앙값과 유형 간 상대 차이로 봅니다.
- 정의와 검증 결과: [docs/data-model.md](docs/data-model.md)

## 디렉터리 구조

```
dags/            Airflow DAG (오케스트레이션만 담당)
  common/        DAG 공용 모듈 (실패 알림 등, DAG로 파싱하지 않음)
ingestion/       외부 API 수집 코드 (Airflow 비의존)
  config/        API 한도·재시도, 휴장일 예외, Airflow pool 설정
  ddl/           raw 테이블 정의 (DAG가 매 실행 시 반복 적용)
dbt/             staging / mart 변환 모델과 테스트 (Airflow 이미지 안 전용 가상환경에서 실행)
streaming/       Kafka 프로듀서·컨슈머
tools/           재생(replay)·부하 테스트 등 보조 도구
tests/           ingestion 단위 테스트
docs/            데이터 모델(data-model.md), 장애·부하 실험 보고서(incidents/)
```

## 로컬 실행 방법

### 준비물

- Docker Desktop (메모리 4GB 이상 할당 권장)

### 1. 환경 변수 파일 만들기

```bash
cp .env.example .env
```

`.env`의 `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`은 비어 있으면 실행되지 않습니다. 아래 명령으로 생성해 채웁니다.

```bash
python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"  # AIRFLOW_FERNET_KEY
python3 -c "import secrets; print(secrets.token_urlsafe(32))"                            # AIRFLOW_JWT_SECRET
```

### 2. 실행

```bash
docker compose up -d --build
```

첫 실행은 이미지 빌드와 DB 초기화 때문에 몇 분 걸립니다. 상태 확인:

```bash
docker compose ps
```

`airflow-init`은 `Exited (0)`, 나머지는 `healthy`면 정상입니다.

### 3. 접속

| 대상 | 주소 | 계정 |
|---|---|---|
| Airflow UI | http://localhost:8080 | `.env`의 `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| 적재용 DB (Postgres) | `localhost:5433` | `.env`의 `WAREHOUSE_DB_*` |

### 실패 알림 (Slack, 선택)

태스크가 재시도를 모두 쓰고 최종 실패하면 Slack으로 알립니다 (대상 날짜·소스·오류·Airflow 로그 링크). 재시도 중에는 보내지 않습니다.

1. Slack에서 Incoming Webhook을 만들고 주소를 `.env`의 `SLACK_WEBHOOK_URL`에 넣습니다. (웹훅 주소는 비밀값: 커밋·공유 금지)
2. 환경 변수는 컨테이너를 다시 만들어야 반영됩니다: `docker compose up -d`

비워 두면 알림 내용은 해당 태스크 로그에만 남습니다 (`Slack 웹훅 미설정`).

### 빈 날 점검과 놓친 실행

- Mac·Docker가 꺼져 놓친 평일 실행은 다시 켜면 날짜별로 차례로 실행됩니다 (`catchup=True`).
- 매 실행 끝에 "받았어야 할 날짜"에 성공한 수집이 있는지 점검합니다. 빠진 날이 있으면 `check_collection_gaps` 태스크가 실패하고 날짜 목록과 복구 명령이 알림으로 옵니다.
- 앞에서 하나라도 실패하면 마지막 `fail_run_if_any_task_failed` 태스크가 실패해 DAG 실행이 실패로 표시되고, 실패한 태스크 목록이 담긴 요약 알림이 1건 갑니다.

### 재시도와 시간 제한

- 재시도해도 소용없는 오류(인증키 없음·잘못된 키, DART 하루 한도 초과 등)는 재시도 없이 바로 실패하고 알림이 갑니다. 네트워크 오류·데이터 공개 지연은 소스별 간격으로 재시도합니다 (`ingestion/config/sources.yaml`).
- 모든 태스크는 3시간이 지나면 중단됩니다 (`ingestion/config/monitoring.yaml`). 멈춘 실행 하나가 뒤의 실행을 모두 막지 않게 하려는 장치입니다.
- 로컬 Mac이 절전 상태여도 실행이 이어지도록 Airflow 실행 API 토큰 수명을 6시간으로 늘려 두었습니다 (`docker-compose.yml`, 로컬 전용). 배경: [docs/incidents/2026-12-stage2-ops-review.md](docs/incidents/2026-12-stage2-ops-review.md)

### 수동 실행 (특정 날짜 수집)

Airflow UI에서 `daily_batch` → Trigger → `target_date`에 날짜(YYYY-MM-DD) 입력. 또는:

```bash
docker compose exec airflow-scheduler airflow dags trigger daily_batch -c '{"target_date":"2026-11-20"}'
```

DAG는 처음에 일시정지(paused) 상태로 만들어지므로, UI에서 켜야 실행됩니다. 켜는 순간 가장 최근 예정 시각분이 한 번 실행됩니다.

적재 결과 확인:

```bash
docker compose exec warehouse-db psql -U warehouse -d warehouse -c "select target_date, status, loaded_count from raw.ingestion_batch order by started_at desc limit 5;"
```

### 과거 기간 백필

매일 도는 `daily_batch`를 과거 날짜에 그대로 실행합니다. 날짜는 **실행일** 기준이며, 각 실행은 그 직전 거래일을 수집합니다. 백필 실행에서는 dbt를 건너뛰므로 끝난 뒤 한 번 `dbt build`를 실행합니다.

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id daily_batch --from-date 2024-12-02 --to-date 2026-11-23 --max-active-runs 3
```

이미 성공한 날짜는 건너뜁니다. 다시 받으려면 `--reprocess-behavior completed`를 붙입니다. raw에는 새 배치로 쌓이고 staging·mart는 가장 최근 정상 배치를 쓰므로 결과는 같습니다.

### dbt 직접 실행

DAG가 수집 뒤 자동으로 `dbt build`를 실행합니다 (모델 + 데이터 검사 + 유닛 테스트). 유닛 테스트는 작은 가짜 입력과 손으로 계산한 기대값으로 계산식만 확인합니다 (`dbt/models/unit_tests.yml`). 따로 돌릴 때는 컨테이너 안에서:

```bash
docker compose exec airflow-scheduler bash -c "cd dbt && /opt/dbt-venv/bin/dbt build --profiles-dir . --target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
```

### 단위 테스트

```bash
python3 -m venv .venv && .venv/bin/pip install pytest requests pyyaml exchange_calendars==4.13.3
.venv/bin/python -m pytest
```

### 4. 종료

```bash
docker compose down      # 컨테이너만 정리 (데이터 유지)
docker compose down -v   # DB 볼륨까지 삭제 (완전 초기화)
```

## 시간대 주의

- Airflow 기본 시간대는 `Asia/Seoul`(KST)로 설정되어 있어, DAG 스케줄은 KST 기준으로 해석됩니다.
- Airflow 내부 저장값은 항상 UTC입니다. UI 표시 시간대는 UI의 사용자 설정에서 바꿀 수 있습니다.
- DAG의 `start_date`는 `pendulum.datetime(..., tz="Asia/Seoul")`처럼 시간대를 명시합니다. `pendulum.datetime`의 기본 시간대는 UTC라서, 생략하면 위 설정이 무시되고 cron이 UTC로 해석됩니다.
- 처리 대상 날짜는 현재 시각이 아니라 Airflow 실행 날짜(logical date) 기준으로 정합니다 (재실행 시 결과가 같도록).

## 진행 상황

단계별 계획과 설계 결정은 [AGENTS.md](AGENTS.md)에서 관리합니다.
