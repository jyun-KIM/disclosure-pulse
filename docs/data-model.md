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

## staging 배치 선택 규칙 (dbt 매크로 `selected_raw`)

소스·대상 날짜별로 **가장 최근에 성공했고 0건이 아닌 배치**의 행만 사용한다. (아래는 시세 예시, 공시는 `source = 'dart_disclosure'`)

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

모든 staging 모델은 `dbt/macros/selected_raw.sql` 하나로 이 규칙을 적용한다.

1-1 단위 검증(임시 Postgres, 실제 API 응답 3건): 정상 배치 → 원천 정정 배치 → 중간 실패 배치 → 0건 배치 순으로 넣었을 때 정정 배치가 선택되고, 실패·0건 배치는 무시됨을 확인.

## 수집 흐름 (`daily_batch` DAG)

```
ensure_raw_tables ─┬► plan_price_targets ─► collect_daily_price      (날짜별 동적 매핑, pool=data_go_kr)
 (DDL 반복 실행)    │   직전 거래일 + 휴장 평일 탐색
                   └► plan_dart_targets  ─► collect_dart_disclosure  (날짜별 동적 매핑, pool=dart)
                       직전 거래일 ~ 실행일 전날, 주말 포함

collect_* 공통 (ingestion/collect.py)
  ├ start_batch: running 기록 (커밋)
  ├ fetch: 전체 페이지 수신 (소스별 클라이언트)
  ├ 결과 판정 (아래 표)
  ├ complete_batch: raw 행 + success (한 트랜잭션)
  └ 실패 시 fail_batch: failed + 오류 메시지 → Airflow 재시도
```

| 달력 예상 | API 결과 | 처리 |
|---|---|---|
| 무관 | 데이터 있음 | 적재 (달력이 휴장이었으면 경고 로그 → 예외 목록에 추가 검토) |
| 휴장 | 0건 | 성공·0건 기록 = 휴장 확인 |
| 거래일 | 0건 | 실패 기록 후 재시도 (공개 지연 또는 달력 오류) |
| 무관 | 받은 건수 ≠ API 전체 건수 | 실패 기록 후 재시도 |
| 무관 | (DART) 접수번호 중복 = 페이지 경계에서 정렬이 흔들림 | 실패 기록 후 재시도 (건수는 같아 보여도 같은 수만큼 누락) |

1-3 단위 검증(실제 스택): 11/20 2회 적재 → raw 1,870행·배치 2개, 선택 규칙 적용 시 935행·키 중복 없음 / 7/17 → 휴장 확인 / 11/24(미공개) → 실패 기록 + 재시도 대기 / `request_params`와 로그 파일에 인증키 없음.

1-4 단위 검증(실제 스택): 11/23(월) → 공시 160건(2페이지), 접수번호 중복 없음, 접수일 = 대상 날짜, 접두어 `[기재정정]` 17·`[첨부추가]` 1 / 11/22(일) → 공시·시세 모두 0건 성공(비거래일) / `request_params`와 로그 파일에 DART 인증키 없음.

## 정정공시 처리 (1-4)

DART 목록에는 정정공시가 어떤 원공시를 고친 것인지 알려주는 필드가 없다. 보고서명 앞의 `[기재정정]` 같은 접두어로만 정정임을 알 수 있다.

**측정** (2026년 9~10월 KOSPI 공시 7,795건, `last_reprt_at=N`. 같은 기간 `Y`(최종본만)는 7,272건 → 523건이 이후 정정된 구버전)

| 원공시와 짝짓는 방식 | 결과 (DART 최종본 표시와 비교) |
|---|---|
| 같은 회사 + 같은 보고서명을 한 묶음으로 | 오연결 3,701건 (임원 소유상황보고서처럼 같은 이름으로 반복되는 공시를 모두 하나로 묶음) |
| 정정 접두어 공시만, 같은 회사·같은 이름의 직전 공시에 연결 | 563건 연결 중 172건(31%) 오연결. 한 회사가 같은 이름(예: 단일판매·공급계약체결)으로 여러 건을 냄 |

→ 짝짓기는 하지 않는다. 대신 접두어로 종류를 나누고, **이벤트 날짜는 시장이 처음 안 날(원공시 접수일)** 로 둔다.

| 접두어 | 9~10월 건수 | 성격 | staging `disclosure_kind` | 분석 이벤트 |
|---|---|---|---|---|
| 없음 | 6,801 | 원공시 | `original` | 포함 |
| `[발행조건확정]` | 47 | 최종 발행가 등 **새 정보** | `original` | 포함 |
| `[기재정정]` | 915 | 내용 수정 (오타 ~ 금액 변경) | `amendment` | '정정' 유형 별도 이벤트, 기본 분석에선 제외 |
| `[정정명령부과]`, `[정정제출요구]` | 각 1 | 금융당국의 정정 요구 | `amendment` | 위와 같음 |
| `[첨부정정]`, `[첨부추가]` | 25, 5 | 첨부 파일 수정 | `attachment` | 제외 |
| 그 밖의 접두어 | 0 | 처음 보는 접두어 | `unknown` | 제외 + dbt 테스트로 경고 |

- raw에는 모든 버전이 그대로 남으므로, 나중에 정정공시 원문을 파싱해 정확히 연결(C안)하더라도 재수집이 필요 없다.
- 비고(`rm`)에 `정`이 붙은 공시(9~10월 523건, 위 구버전 수와 일치)는 "이후 정정됨" 표시다. 하지만 **받은 시점 기준**이라 그 뒤 정정되면 바뀌므로, 날짜별로 한 번 받는 raw에선 참고용으로만 쓴다.
- 목록 API에는 공시 본문이 없다. 정정 내용(예: 계약금액 변경)은 본문에 있으며, 필요해지면 raw의 접수번호로 원문을 받는다.

## staging (1-5, dbt 뷰)

| 모델 | 키 | 내용 |
|---|---|---|
| `staging.stg_krx__daily_price` | (`stock_code`, `trade_date`) | 숫자·날짜 형 변환. 거래 없던 날(`volume = 0`) API가 0으로 주는 시가·고가·저가는 null, `has_trades` 칼럼 |
| `staging.stg_dart__disclosure` | `rcept_no` | 보고서명 공백 정리, 접두어 분리(`report_prefix`, `report_base_nm`), `disclosure_kind`(위 정정공시 표), 접수일 날짜 변환 |
| `staging.stg_krx__stock` | (`stock_code`, `first_trade_date`) | 시세에서 파생한 종목 마스터. (종목명·ISIN·시장)이 같았던 연속 구간별 1행, `is_latest` |
| `staging.dart_report_prefix` (seed) | `report_prefix` | 접두어 → 공시 종류 표 (`dbt/seeds/dart_report_prefix.csv`) |

dbt 테스트: 키 유니크(조합 유니크는 `dbt/tests/generic/unique_combination.sql`), 키·종가·종류 not null, `disclosure_kind` 허용값(`unknown`이면 경고), 상장사 공시의 `stock_code` not null(경고).

1-5 단위 검증(실제 스택): raw에 날짜마다 배치 2개(11/20, 11/23 각 1,870행) → staging 각 935행, 조합 유니크 통과 / 공시 160건 = original 142·amendment 17·attachment 1 / 거래 없던 50행은 시가 null / dbt build 20개(seed 1·뷰 3·테스트 16) 모두 통과 / DAG로 11/23 재수집(시세 배치 3개째) → staging은 그대로 935행·160건, 새 배치를 사용.

## mart (1-6, dbt 테이블)

| 테이블 | 키 | 내용 |
|---|---|---|
| `mart.mart_market_return` | `trade_date` | 시장 일간 수익률. 수집한 KOSPI 전 종목 시가총액 가중 (KOSPI 지수 근사) |
| `mart.mart_universe_kospi200` | (`rebalance_base_date`, `stock_code`) | KOSPI 200 근사: 5·11월 마지막 거래일 시가총액 상위 200 보통주(스팩·리츠 제외), 6·12월 둘째 목요일 다음 날부터 적용 |
| `mart.mart_disclosure_reaction` | `rcept_no` | 공시 1건 = 1행. 유형, 기본 분석 대상 여부, 유니버스 포함 여부, 1일·5일 수익률(원·시장·초과), 거래량 비율, 계산 상태 |

중간 계산(`int_trading_days`, `int_stock_daily_returns`)은 ephemeral이라 DB 객체 없이 mart 쿼리 안에 들어간다.

### 수익률 정의 (DART 목록에는 접수 시각이 없음)

```
          day -1        day 0           day +1         ...   day +5
접수일 →  (기준 종가)   접수일 또는      
                        그 후 첫 거래일
1일 수익률:  day -1 종가 ─────────────────► day +1 종가
5일 수익률:  day -1 종가 ───────────────────────────────────► day +5 종가
```

- 장중 공시든 장 마감 후 공시든 반응이 창 안에 들어간다. 대신 창이 하루 길어 다른 뉴스가 섞일 수 있다.
- **일간 수익률 = `vs / (종가 - vs)`**. `종가 - vs`는 거래소가 정한 그날 기준가라서, 액면분할·권리락 날에도 맞는 수익률이 나온다. 종가 비율로 계산하면 이런 날 수익률이 깨진다(10/1~11/23 중 9종목·일). 검증: API 등락률(`fltRt`)과 34,748행 전부 소수 둘째 자리까지 일치.
- 창 수익률 = 일간 수익률 누적곱. 초과 수익률 = 종목 누적 - 시장 누적.
- 시장 가중치는 전일 시가총액 = 오늘 시가총액 / (1 + 오늘 수익률). 전날 시세가 없어도 계산된다.
- 거래량 비율 = day 0~+1 평균 / day -20~-1 평균 (기준 20일이 다 있어야 계산).

### 공시 유형 분류 (`dbt/seeds/disclosure_type_rules.csv`)

보고서명(정정 접두어 제외)을 정규식 규칙표와 우선순위 순으로 대조해, 처음 맞는 유형 하나를 붙인다. 맞는 규칙이 없으면 `미분류`(5단계에서 Jev로).
분석 제외 유형(`is_analysis_target = false`): 증권 발행 서류(파생결합증권 투자설명서 등, 9~10월 원공시의 31%), 계열사 거래(공정위), 지배구조·기업집단 정기보고.
`is_default_event` = 원공시 + 분석 제외 유형 아님. 정정공시는 같은 유형이 붙지만 기본 분석에선 빠진다.

### 수집 구간과 계산 상태 (`return_status`)

거래일 달력은 수집된 시세 날짜 그대로다. 백필 전처럼 수집이 빠진 기간이 있으면 "직전 거래일"이 몇 달 전 날짜가 되는 문제가 있어, 앞 거래일과 10일(`max_trading_gap_days`) 넘게 떨어지면 구간을 나누고 구간을 넘는 계산은 하지 않는다.

| 상태 | 뜻 | 풀리는 시점 |
|---|---|---|
| `complete` | 1일·5일 모두 계산 | |
| `partial` | 1일만 계산, day +5가 아직 안 옴 | 며칠 뒤 자동 (mart는 매일 재생성) |
| `pending` | day +1도 아직 안 옴 | 다음 수집 후 자동 |
| `data_gap` | 직전 거래일이나 창 안의 거래일이 수집되지 않음 | 백필 후 |
| `missing_days` | 거래일은 있는데 그 종목 시세가 없음 (상장폐지 등) | |
| `no_price` | 시세 수집 대상이 아닌 종목 | |

### 1-6 단위 검증 (실제 스택)

검증용으로 2026-05-29(유니버스 기준일)와 10/1~11/21을 소규모 수집(호출 91회, 실패 0, 10/5·10/9는 휴장 확인). 정식 백필은 1-7.

- dbt build 42개 모두 통과 (seed 2·뷰 3·테이블 3·테스트 34)
- 유니버스: 5/29 기준 200종목, 2026-06-12 ~ 12-10 적용. 1~3위 삼성전자·SK하이닉스·SK스퀘어
- 수익률 손계산 대조: 무작위 5건의 1일·5일 수익률이 종가 비율 계산과 소수 여섯째 자리까지 일치
- 시장 수익률 누적(10/2~11/23) -32.4% ↔ 전체 시가총액 변화 -32.9%로 일관 (이 기간 시장이 크게 하락)
- 계산 상태: complete 7,047 / partial 638(11/17~20) / pending 159(11/23) / data_gap 966(5/29·10/1, 직전 거래일 미수집)
- 기본 분석 대상 중 미분류 2.1%(10~11월), 3.4%(5/29)

**해석 주의**: 이 기간 유니버스 종목의 동일가중 평균 일간 수익률이 시가총액 가중 시장보다 하루 평균 0.33%p 높았다(대형주가 더 많이 하락). 그래서 공시 유형 대부분의 평균 초과 수익률이 양수로 나온다. 공시 효과가 아니라 규모 효과이므로, 유형별 비교는 유형 간 상대 차이나 중앙값으로 보거나 동일가중 시장 수익률을 함께 두는 보완이 필요하다 (백필 후 재검토).
