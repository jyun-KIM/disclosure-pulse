{{ config(indexes=[{'columns': ['day_index'], 'unique': True}, {'columns': ['trade_date'], 'unique': True}]) }}
-- 거래일 달력: 수집된 시세 날짜를 그대로 거래일로 쓴다 (데이터가 판단).
-- 수집이 빠진 기간(백필 전 등)이 있으면 앞 거래일과의 간격이 커진다. 그 지점에서 구간(segment)을 나눠
-- "앞 거래일", "n거래일 뒤" 계산이 빠진 기간을 건너뛰지 않게 한다.
-- day_index는 연속 정수이고 구간은 day_index 순서로 이어지므로, 두 날의 segment_id가 같으면 그 사이도 모두 같은 구간이다.
with days as (
    select distinct trade_date
    from {{ ref('stg_krx__daily_price') }}
),

indexed as (
    select
        trade_date,
        row_number() over (order by trade_date)                 as day_index,
        {{ dbt.datediff('lag(trade_date) over (order by trade_date)', 'trade_date', 'day') }} as gap_days
    from days
)

select
    trade_date,
    day_index,
    gap_days,
    sum(case when gap_days is null or gap_days > {{ var('max_trading_gap_days') }} then 1 else 0 end)
        over (order by trade_date) as segment_id
from indexed
