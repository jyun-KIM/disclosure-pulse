# 주식 데이터 파이프라인 프로젝트

## 목적
- 데이터 엔지니어 직무 포트폴리오용 개인 프로젝트
- 핵심 질문: **"공시 유형별로, 공시가 나온 뒤 주가가 어떻게 움직였나?"**
- 결과물의 핵심은 대시보드가 아니라 "믿고 쓸 수 있는 데이터"와 그 설계 근거
- 보여주고 싶은 역량
  - 실시간 스트리밍 및 배치 파이프라인 설계·운영
  - 분산 처리 원리의 이해와 적용 (Kafka 파티션·컨슈머 그룹, Spark)
  - 파이프라인 장애(지연, 유실, 중복) 디버깅 및 해결
  - 상시 운영과 모니터링
  - 부하 상황에서 병목 진단 및 개선 (전후 수치로 증명)

## 전체 구조
수집 → raw(원천 그대로) → staging(정제·중복 제거) → mart(분석용) → 활용(대시보드, 알림)

- 배치: Airflow가 매일 장 마감 후 실행 (종목 정보, 일별 시세, DART 공시)
- 스트리밍: 웹소켓 → 프로듀서 → Kafka → 컨슈머 (Airflow 밖에서 상시 실행)
- Airflow는 오케스트레이션만 담당. 무거운 변환은 dbt/DB에 위임
- 분류: 공시·뉴스를 룰로 1차 분류 → 애매한 것만 Jev → 확신도 낮으면 검토 큐

## 데이터 소스
| 소스 | 용도 | 비고 |
|---|---|---|
| DART OpenAPI | 공시 목록·본문 | 무료, 일 10,000건 호출 제한. 정정공시 처리 필요 |
| 공공데이터포털 `금융위원회_주식시세정보` | 일별 시세 | 원천 API 직접 연동. `https://apis.data.go.kr/1160100/GetStockSecuritiesInfoService_V2/getStockPriceInfo_V2` (경로에 `/service/` 없음). **D일 데이터는 D+1 영업일 13시 이후 제공**, 30 tps, 1회 최대 10,000건, 모든 값이 문자열. 제3자 재배포 금지(KRX 라이선스) → 원천 데이터는 레포에 커밋하지 않음 |
| 업비트 웹소켓 | 실시간 체결 (1순위) | 24시간 데이터, 개발·부하 테스트용 |
| 한국투자증권 OpenAPI 웹소켓 | 실시간 체결 (2순위) | 계좌 필요, 장중(09:00~15:30)만. 실시간 체결가 tr_id `H0STCNT0` |

## 결정 사항
- **로컬 우선**: Docker Compose로 Airflow + Postgres + (3단계부터) Kafka
- **웨어하우스**: 로컬 Postgres로 시작 → 배치가 안정되면 BigQuery로 이전
  - 이전 기준: 일 배치가 며칠간 무인으로 안정 동작, 같은 날짜 재실행 시 결과 동일, dbt 테스트 계속 통과
- **수집 범위**: KOSPI 200 종목부터 시작, 이후 확대
- **비밀값**: API 키는 `.env`로 관리, `.env`는 반드시 `.gitignore`에 포함 (공개 레포)
- **시간대**: 모든 스케줄은 KST 기준 (Airflow 기본값 UTC에 주의)
- **휴장일**: 일 배치 첫 태스크에서 휴장일이면 이후 태스크 건너뛰기
- **API 한도**: 호출 한도 값은 코드에 하드코딩하지 말고 설정으로 분리, Airflow pool로 동시 호출 제한
- **Airflow 버전**: 3.4.0. 버전은 `Dockerfile`의 `ARG` 한 곳에서 관리하고 `apache-airflow==버전`을 함께 고정 설치
- **Executor**: LocalExecutor (Celery·Redis 없이 단일 머신 병렬 실행, 필요해지면 Celery로 전환)
- **Postgres 분리**: 컨테이너 2개. `airflow-db`(메타데이터, 외부 비노출) / `warehouse-db`(raw·staging·mart, 호스트 5433)
- **이미지**: 공식 이미지를 `Dockerfile`로 확장 (`_PIP_ADDITIONAL_REQUIREMENTS`는 쓰지 않음)
- **적재 DB 접속**: `AIRFLOW_CONN_WAREHOUSE_DB` 환경변수로 주입, DAG에선 `conn_id="warehouse_db"`
- **Fernet 키·JWT 시크릿**: `.env` 필수값, 기본값 없음 (공개 레포에 고정 시크릿이 남지 않게)
- **DAG 시간대**: `start_date`는 `pendulum.datetime(..., tz="Asia/Seoul")`로 명시. `pendulum.datetime` 기본 tz는 UTC라 `default_timezone` 설정이 무시됨 (0단계 검증에서 확인: cron `0 18`이 KST 03시에 실행)
- **컨테이너 OS 시간대**: UTC 유지 (`TZ` 미설정). `datetime.now()` 의존 버그가 가려지지 않게
- **적재 DB 구조**: DB 1개 안에 스키마 `raw` / `staging` / `mart`. 상세는 `docs/data-model.md`
- **raw 저장 형태**: 레코드 1건 = 1행, 원본은 `payload jsonb` 통째로 + 공통 칼럼(`batch_id`, `target_date`, `request_params`, `ingested_at`). 키는 payload에서 꺼낸 생성 칼럼
- **raw 재수집**: 지우지 않고 쌓음(append-only). staging은 대상 날짜별 "가장 최근에 성공했고 0건이 아닌 배치"만 사용
- **수집 배치 기록**: `raw.ingestion_batch`에 배치별 상태·API 전체 건수·적재 건수 기록 (부분 실패·0건 배치를 최신으로 잘못 고르지 않게)
- **raw DDL**: `ingestion/ddl/*.sql`, DAG 첫 태스크에서 `create ... if not exists`로 실행. raw엔 유니크·FK 제약 없음
- **주의(1단계에서 확정)**: Airflow 3에서 수동 트리거 run은 `logical_date`가 `None` → 날짜 기준 처리는 `data_interval` 또는 명시적 날짜 파라미터로 설계

## 중복·정확성 원칙
- raw에는 받은 그대로 저장, **중복 제거는 staging에서** (원인 추적을 위해 원본 보존)
- 정확성은 DB 제약이 아니라 **파이프라인이 보장** (BigQuery는 기본키를 강제하지 않음)
  - Postgres 유니크 제약은 개발 중 보조 안전망으로만 사용
  - dbt 테스트(`unique`, `not_null`, 조합 유니크)로 검증
- 멱등성: 현재 시각이 아니라 Airflow 실행 날짜 기준으로 처리, "해당 날짜 삭제 후 재적재" 또는 MERGE
- 키 설계
  - 일별 시세: (종목코드, 날짜)
  - 공시: 접수번호. 정정공시는 새 버전으로 보고 분석에선 최신 버전만 사용
  - 체결: 고유 ID가 없을 수 있음 → (종목, 체결시각, 가격, 수량, 누적거래량)을 해시한 키
- 스트리밍 컨슈머: 최근 N분간 본 키를 메모리 set으로 들고 중복 제거, 최종 방어는 staging
- SQL 문법 차이 주의: `qualify`는 BigQuery만 지원, Postgres에선 서브쿼리 사용

## 단계별 계획
- [x] **0단계 세팅**: 폴더 구조(`dags/`, `ingestion/`, `dbt/`, `streaming/`, `tools/`), docker-compose(Airflow + Postgres), `.env`/`.gitignore`, README 뼈대
- [ ] **1단계 배치**: 종목·일별 시세·공시 수집 DAG → raw 적재 → dbt staging/mart. 멱등성, 과거 기간 백필
- [ ] **2단계 품질·운영**: dbt 테스트, 실패 시 Slack 알림, 재시도·타임아웃, 날짜 파티셔닝
- [ ] **3단계 스트리밍**: Kafka 추가, 업비트 프로듀서/컨슈머, 장중 데이터 저장 후 재생하는 도구
- [ ] **4단계 장애·부하 실험**
  - 장애 실험: 컨슈머 강제 종료(중복), 웹소켓 끊기(유실), 컨슈머 지연(lag)
  - 유실 감지: 누적거래량이 비정상적으로 건너뛰는 구간 탐지
  - 부하 테스트: 재생 속도 10배·100배로 병목 찾기, 개선 전후 처리량·지연 기록
  - 모니터링 지표: 처리량, consumer lag, 중복률, 유실 감지 건수
  - 각 실험은 `docs/incidents/`에 장애 보고서 형식(상황, 원인, 해결, 전후 수치)으로 기록
- [ ] **5단계 Jev 연동**: 룰 → Jev → 검토 큐, 룰 단독 대비 정확도·호출량 비교
- [ ] **6단계 클라우드·마무리**: BigQuery 이전, 일부 상시 운영, Looker Studio 대시보드, README에 아키텍처·설계 이유·문제 해결 정리

## 목표 마트 테이블 (초안)
공시 1건당: 공시 유형, 룰/Jev 분류 결과와 확신도, 공시 후 1일·5일 수익률, 거래량 변화

## 작업 규칙
- 한 번에 다 만들지 말고 단계별로 진행
- 각 단계가 끝나면 **무엇을 왜 그렇게 했는지 설명하고 멈출 것** (면접에서 설계 이유를 설명할 수 있어야 함)
- 설계 결정이 생기면 이 파일의 "결정 사항"에 한 줄씩 추가
- 단계를 끝내면 위 체크리스트를 갱신
- 이 파일은 Claude Code와 Codex가 함께 참고함. `CLAUDE.md`는 이 파일을 가리키기만 함
