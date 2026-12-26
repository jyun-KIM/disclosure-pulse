{{ config(indexes=[{'columns': ['stock_code', 'day_index'], 'unique': True}]) }}
-- 종목별 일간 수익률과 누적합(prefix sum).
--
-- 일간 수익률은 종가 비율(오늘 종가 / 어제 종가)이 아니라 거래소 기준가 대비 등락(vs)으로 계산한다:
--   수익률 = vs / (종가 - vs),  (종가 - vs) = 거래소가 정한 그날의 기준가
-- 액면분할·무상증자·권리락 등으로 기준가가 조정된 날도 올바른 수익률이 나온다.
-- (검증: API 등락률 fltRt와 소수 둘째 자리까지 전 행 일치)
--
-- 누적합: 이 종목의 첫 수집일부터 그날까지의 ln(1+수익률), 거래량, 행 수.
-- a일~b일 누적 수익률 = exp(cum_log[b] - (cum_log[a] - ln(1+r[a]))) - 1 처럼 두 날의 차이로 구해,
-- mart가 범위 조인 없이 (종목, day_index) 등치 조인만 하게 한다.
with base as (
    select
        p.stock_code,
        p.trade_date,
        t.day_index,
        t.segment_id,
        cast(p.price_change as {{ dbt.type_float() }}) / nullif(p.close_price - p.price_change, 0) as daily_return,
        p.volume,
        p.market_cap
    from {{ ref('stg_krx__daily_price') }} as p
    join {{ ref('int_trading_days') }} as t using (trade_date)
)

select
    *,
    ln(1 + daily_return)                                          as log_return,
    sum(ln(1 + daily_return)) over w                              as cum_log_return,
    sum(volume) over w                                            as cum_volume,
    sum(1) over w                                                 as cum_rows  -- row_number()와 같다. BigQuery는 row_number에 범위가 있는 창을 못 쓴다
from base
window w as (partition by stock_code order by day_index rows between unbounded preceding and current row)
