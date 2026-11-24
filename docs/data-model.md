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

종목 목록은 따로 수집하지 않는다. 시세 응답에 종목명·ISIN·시장구분이 있고, DART 목록에 `stock_code`가 있으므로 staging에서 파생한다.
수집 범위는 KOSPI 전체이며, 분석 대상(KOSPI 200 근사) 필터는 mart에서 건다.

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

## 수집 흐름 (`daily_batch` DAG)

```
ensure_raw_tables ─► plan_targets ─► collect_daily_price (대상 날짜별 동적 매핑, pool=data_go_kr)
 (DDL 반복 실행)     (직전 거래일 +       ├ start_batch: running 기록 (커밋)
                      휴장 평일 탐색)      ├ fetch: 전체 페이지 수신
                                           ├ complete_batch: raw 행 + success (한 트랜잭션)
                                           └ 실패 시 fail_batch: failed + 오류 메시지
```

| 달력 예상 | API 결과 | 처리 |
|---|---|---|
| 무관 | 데이터 있음 | 적재 (달력이 휴장이었으면 경고 로그 → 예외 목록에 추가 검토) |
| 휴장 | 0건 | 성공·0건 기록 = 휴장 확인 |
| 거래일 | 0건 | 실패 기록 후 재시도 (공개 지연 또는 달력 오류) |
| 무관 | 받은 건수 ≠ API 전체 건수 | 실패 기록 후 재시도 |

1-3 단위 검증(실제 스택): 11/20 2회 적재 → raw 1,870행·배치 2개, 선택 규칙 적용 시 935행·키 중복 없음 / 7/17 → 휴장 확인 / 11/24(미공개) → 실패 기록 + 재시도 대기 / `request_params`와 로그 파일에 인증키 없음.

## staging / mart 초안

| 테이블 | 키 | 내용 |
|---|---|---|
| `staging.stg_dart__disclosure` | `rcept_no` | 보고서명 공백 정리, 정정 여부, 원공시 묶음 키 (1-4에서 규칙 결정) |
| `staging.stg_krx__daily_price` | (`stock_code`, `trade_date`) | 숫자·날짜 형 변환 |
| `staging.stg_krx__stock` | `stock_code` | 시세에서 파생한 종목 마스터 (종목명 변경 이력 포함) |
| `mart.mart_universe_kospi200` | (`rebalance_date`, `stock_code`) | 6·12월 기준일 시가총액 상위 200 보통주 (KOSPI 200 근사) |
| `mart.mart_disclosure_reaction` | `rcept_no` | 공시 유형, 분류 결과·확신도(5단계), 공시 후 1일·5일 수익률, 거래량 변화 |

## 뒤 단위로 넘긴 결정

| 단위 | 결정 | 배경 |
|---|---|---|
| 1-4 | 정정공시 ↔ 원공시 연결 | DART 목록에 연결 필드 없음, 보고서명 `[기재정정]` 접두어로만 구분 |
| 1-6 | 수익률 기준일 | DART 목록에는 접수 **날짜**만 있고 시각이 없음 → 장 마감 후 공시는 당일 종가에 반영 불가 |
