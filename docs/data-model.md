# 데이터 모델

적재용 DB(`warehouse-db`) 하나 안에 스키마 3개를 둔다.

```
raw      API 응답 원본을 그대로 쌓는 곳          ← Airflow 수집 태스크가 적재
staging  raw를 정제·형 변환·중복 제거한 곳       ← dbt가 raw에서 매번 다시 만듦
mart     분석 질문에 맞춰 조합한 곳              ← dbt가 staging에서 만듦
```

DB를 셋으로 나누지 않고 스키마로 나눈 이유: Postgres는 DB 간 조인이 안 되고, BigQuery로 옮길 때 데이터셋 3개와 1:1로 대응된다.

## raw 설계 원칙

| 결정 | 내용 | 이유 |
|---|---|---|
| 저장 형태 | 레코드 1건 = 1행, 원본은 `payload jsonb`에 통째로 | API 필드가 바뀌어도 수집이 깨지지 않음 (실제로 시세 API가 `_V2`로 바뀌어 있었음). 지금 안 쓰는 필드도 보존. 형 변환은 해석이므로 staging 몫 |
| 재수집 | 지우지 않고 쌓음(append-only), `batch_id`로 구분 | "지우고 다시 넣기"는 0건 응답(시세는 D+1 13시 전엔 0건)에 멀쩡한 데이터를 지울 수 있음. 원천 정정 추적, 장애 원인 추적 가능 |
| 테이블 생성 | `ingestion/ddl/*.sql`을 DAG 첫 태스크에서 실행 (`create ... if not exists`) | 빈 DB에서도 자동 생성, 여러 번 실행해도 안전. JSONB 덕분에 raw 칼럼이 거의 안 바뀌므로 마이그레이션 도구 불필요 |
| 제약 | 유니크·FK 제약 없음 | 중복도 "받은 그대로"의 일부. 정확성은 staging + dbt 테스트가 보장 (BigQuery는 제약을 강제하지 않음) |

### 공통 칼럼

| 칼럼 | 의미 |
|---|---|
| `batch_id` | 어느 수집 배치로 들어왔는지 (`raw.ingestion_batch` 참조) |
| `target_date` | 어느 날짜의 데이터를 받으려 했는지 (요청 기준) |
| `payload` | API 원본 레코드 (jsonb) |
| `request_params` | 요청 조건 (jsonb, **인증키 제외**) |
| `ingested_at` | 실제로 받은 시각 |
| 키 칼럼 | `payload`에서 꺼낸 생성 칼럼(`generated always ... stored`). payload와 어긋날 수 없고, 형 변환하지 않음 |

## raw 테이블

| 테이블 | 원천 | 1행 | 키 칼럼 |
|---|---|---|---|
| `raw.ingestion_batch` | (수집 코드가 기록) | 수집 1회 | `batch_id` (PK) |
| `raw.dart_disclosure` | DART `list.json`의 `list[]` | 공시 1건 | `rcept_no` |
| `raw.daily_price` | `getStockPriceInfo_V2`의 `items.item[]` | 종목 × 기준일 1건 | `srtn_cd`, `bas_dt` |
| (1-2 단위) | 종목 목록 / KOSPI 200 구성종목 | | |
| (1-3 단위) | 휴장일 | | |

### `raw.ingestion_batch`가 필요한 이유

데이터 행만 쌓으면 "가장 최근 배치"가 정상 배치인지 알 수 없다.

- 3페이지 중 2페이지만 받고 실패한 배치가 최신이면 → 데이터 일부 유실
- 0건 배치가 최신이면 → "API가 0건을 줬다"(휴장일 또는 아직 미공개)인지 "실패했다"인지 구분 불가

그래서 배치마다 상태(`running`/`success`/`failed`), API가 알려준 전체 건수, 실제 적재 건수를 기록한다.

## staging 선택 규칙 (1-5 단위에서 dbt로 구현)

대상 날짜별로 **가장 최근에 성공했고 0건이 아닌 배치**의 행만 사용한다.

```sql
-- Postgres에는 qualify가 없으므로 서브쿼리 사용
select p.*
from raw.daily_price p
join (
  select target_date, batch_id from (
    select target_date, batch_id,
           row_number() over (partition by target_date order by finished_at desc) as rn
    from raw.ingestion_batch
    where source = 'daily_price' and status = 'success' and loaded_count > 0
  ) b where rn = 1
) latest using (target_date, batch_id)
```

1-1 단위 검증(임시 Postgres, 실제 API 응답 3건): 정상 배치 → 원천 정정 배치 → 중간 실패 배치 → 0건 배치 순으로 넣었을 때 정정 배치가 선택되고, 실패·0건 배치는 무시됨을 확인.

## staging / mart 초안

| 테이블 | 키 | 내용 |
|---|---|---|
| `staging.stg_dart__disclosure` | `rcept_no` | 보고서명 공백 정리, 정정 여부, 원공시 묶음 키 (1-4에서 규칙 결정) |
| `staging.stg_krx__daily_price` | (`stock_code`, `trade_date`) | 숫자·날짜 형 변환 |
| `mart.mart_disclosure_reaction` | `rcept_no` | 공시 유형, 분류 결과·확신도(5단계), 공시 후 1일·5일 수익률, 거래량 변화 |

## 뒤 단위로 넘긴 결정

| 단위 | 결정 | 배경 |
|---|---|---|
| 1-2 | KOSPI 200 구성종목 출처 | 시세 API에는 지수 구성 정보가 없음 |
| 1-3 | 시세 수집 시각, 휴장일 판단 | 시세는 D+1 영업일 13시 이후 제공. 0건은 휴장일과 미공개를 구분 못 함 |
| 1-3 | `batch_id` 형식, 수동 실행 시 날짜 | Airflow 3 수동 실행은 `logical_date`가 `None` |
| 1-4 | 정정공시 ↔ 원공시 연결 | DART 목록에 연결 필드 없음, 보고서명 `[기재정정]` 접두어로만 구분 |
| 1-6 | 수익률 기준일 | DART 목록에는 접수 **날짜**만 있고 시각이 없음 → 장 마감 후 공시는 당일 종가에 반영 불가 |
