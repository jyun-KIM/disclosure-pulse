{{ config(
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'month'},
    cluster_by=['disclosure_type']
) }}
-- partition_by, cluster_by는 BigQuery에서만 쓰인다.
-- 공시 1건 = 1행: 공시 유형과 공시 후 주가 반응.
--
-- 이벤트 날짜 (DART 목록에는 접수 시각이 없음)
--   day 0  = 접수일 당일 또는 그 이후 첫 거래일
--   day -1 = day 0 직전 거래일 (수익률 기준: 이날 종가)
--   1일 수익률 = day -1 종가 → day +1 종가 (day 0, +1 두 날의 일간 수익률 누적)
--   5일 수익률 = day -1 종가 → day +5 종가 (day 0 ~ +5 여섯 날 누적)
--   장중 공시든 장 마감 후 공시든 반응이 창 안에 들어간다.
--
-- 초과 수익률 = 종목 누적 수익률 - 시장(시가총액 가중) 누적 수익률
-- 거래량 비율 = day 0 ~ +1 평균 거래량 / day -20 ~ -1 평균 거래량
--
-- 계산 방식: 범위 조인 대신 누적합(int_stock_daily_returns, mart_market_return)의 차이를 쓴다.
--   [a, b] 구간 합 = cum[b] - (cum[a] - 값[a])  → a일·b일 두 행만 등치 조인하면 된다.
--   "창 안의 모든 날에 시세가 있어야 한다"는 조건은 행 수 누적(cum_rows)의 차이로 확인한다.
--
-- 창에 필요한 거래일이 아직 오지 않았으면 비워 두고, 매일 다시 만들어지며 채워진다.
-- 이벤트 목록·유형 분류·day 0은 int_disclosure_events에서 온다.
{% set max_window = 5 %}
{% set volume_baseline_days = 20 %}

with events as (
    select * from {{ ref('int_disclosure_events') }}
),

calendar_bounds as (
    select max(day_index) as max_day_index
    from {{ ref('int_trading_days') }}
),

universe as (
    select
        e.rcept_no,
        {{ any_true('u.stock_code is not null') }} as in_universe
    from events as e
    join (
        select distinct rebalance_base_date, effective_from, effective_to
        from {{ ref('mart_universe_kospi200') }}
    ) as r
        on e.event_date between r.effective_from and r.effective_to
    left join {{ ref('mart_universe_kospi200') }} as u
        on u.rebalance_base_date = r.rebalance_base_date
       and u.stock_code = e.stock_code
    group by e.rcept_no
),

priced_stocks as (
    select distinct stock_code from {{ ref('int_stock_daily_returns') }}
),

joined as (
    select
        e.*,
        b.max_day_index,
        un.in_universe,
        ps.stock_code is not null                                     as has_price_data,
        -- 달력: 창 끝날과 거래량 기준 시작일이 day 0과 같은 수집 구간인지
        cal1.segment_id = e.seg                                       as cal_ok_1d,
        cal5.segment_id = e.seg                                       as cal_ok_5d,
        calv.segment_id = e.seg                                       as cal_ok_baseline,
        -- 종목: 창 안 시세 행 수 (= 거래일 수여야 빠진 날 없음)
        s1.cum_rows - s0.cum_rows + 1                                 as stock_days_1d,
        s5.cum_rows - s0.cum_rows + 1                                 as stock_days_5d,
        exp(s1.cum_log_return - (s0.cum_log_return - s0.log_return)) - 1  as cum_ret_1d,
        exp(s5.cum_log_return - (s0.cum_log_return - s0.log_return)) - 1  as cum_ret_5d,
        (s1.cum_volume - (s0.cum_volume - s0.volume)) / 2.0          as event_avg_volume,
        -- 거래량 기준: day -20 ~ -1
        sm1.cum_rows - smv.cum_rows + 1                               as baseline_days,
        cast(sm1.cum_volume - (smv.cum_volume - smv.volume) as numeric) / {{ volume_baseline_days }}
                                                                      as baseline_avg_volume,
        exp(m1.cum_log_market_return - (m0.cum_log_market_return - m0.log_market_return)) - 1 as mkt_ret_1d,
        exp(m5.cum_log_market_return - (m0.cum_log_market_return - m0.log_market_return)) - 1 as mkt_ret_5d
    from events as e
    cross join calendar_bounds as b
    left join universe as un using (rcept_no)
    left join priced_stocks as ps on ps.stock_code = e.stock_code
    left join {{ ref('int_trading_days') }} as cal1 on cal1.day_index = e.i0 + 1
    left join {{ ref('int_trading_days') }} as cal5 on cal5.day_index = e.i0 + {{ max_window }}
    left join {{ ref('int_trading_days') }} as calv on calv.day_index = e.i0 - {{ volume_baseline_days }}
    left join {{ ref('int_stock_daily_returns') }} as s0
        on s0.stock_code = e.stock_code and s0.day_index = e.i0
    left join {{ ref('int_stock_daily_returns') }} as s1
        on s1.stock_code = e.stock_code and s1.day_index = e.i0 + 1
    left join {{ ref('int_stock_daily_returns') }} as s5
        on s5.stock_code = e.stock_code and s5.day_index = e.i0 + {{ max_window }}
    left join {{ ref('int_stock_daily_returns') }} as sm1
        on sm1.stock_code = e.stock_code and sm1.day_index = e.i0 - 1
    left join {{ ref('int_stock_daily_returns') }} as smv
        on smv.stock_code = e.stock_code and smv.day_index = e.i0 - {{ volume_baseline_days }}
    left join {{ ref('mart_market_return') }} as m0 on m0.day_index = e.i0
    left join {{ ref('mart_market_return') }} as m1 on m1.day_index = e.i0 + 1
    left join {{ ref('mart_market_return') }} as m5 on m5.day_index = e.i0 + {{ max_window }}
),

judged as (
    select
        *,
        -- 창이 다 찼는지: 창 끝날까지 같은 수집 구간이고, 종목 시세가 창의 모든 날에 있음
        has_base_day and coalesce(cal_ok_1d, false) and stock_days_1d = 2
            and mkt_ret_1d is not null                                          as ok_1d,
        has_base_day and coalesce(cal_ok_5d, false) and stock_days_5d = {{ max_window + 1 }}
            and mkt_ret_5d is not null                                          as ok_5d,
        -- 마지막 수집일을 넘어가는 창 → 아직 오지 않음 (나중에 채워짐)
        event_date is null or i0 + 1 > max_day_index                           as pending_1d,
        event_date is null or i0 + {{ max_window }} > max_day_index            as pending_5d
    from joined
)

select
    rcept_no,
    rcept_date,
    corp_code,
    corp_name,
    stock_code,
    report_nm,
    report_base_nm,
    disclosure_kind,
    disclosure_type,
    classification_method,
    classification_confidence,
    is_subsidiary_matter,
    is_default_event,
    in_universe,
    event_date,
    case when ok_1d then cum_ret_1d end                      as ret_1d,
    case when ok_5d then cum_ret_5d end                      as ret_5d,
    case when ok_1d then mkt_ret_1d end                      as market_ret_1d,
    case when ok_5d then mkt_ret_5d end                      as market_ret_5d,
    case when ok_1d then cum_ret_1d - mkt_ret_1d end         as abnormal_ret_1d,
    case when ok_5d then cum_ret_5d - mkt_ret_5d end         as abnormal_ret_5d,
    case
        when ok_1d and coalesce(cal_ok_baseline, false)
         and baseline_days = {{ volume_baseline_days }} and baseline_avg_volume > 0
        then cast(event_avg_volume / baseline_avg_volume as {{ dbt.type_float() }})  -- 두 DB의 타입을 같게
    end                                                      as volume_ratio,
    case
        when not has_price_data            then 'no_price'      -- 시세 수집 대상이 아닌 종목
        when ok_5d                         then 'complete'
        when ok_1d and pending_5d          then 'partial'       -- 1일만 계산, 5일은 아직
        when pending_1d                    then 'pending'       -- 아직 창이 오지 않음
        -- 직전 거래일이나 창 안의 거래일이 수집되지 않은 기간에 걸림 (백필하면 풀림)
        when not has_base_day
          or not coalesce(cal_ok_1d, false)
          or (not coalesce(cal_ok_5d, false) and not pending_5d)
                                           then 'data_gap'
        else 'missing_days'                                     -- 거래일은 다 있는데 종목 시세가 빠진 날 (상장폐지 등)
    end                                                      as return_status
from judged
