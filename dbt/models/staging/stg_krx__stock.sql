-- 종목 마스터: 별도 수집 없이 일별 시세에서 파생. 1행 = 종목 × (종목명·ISIN·시장이 같았던 연속 구간)
-- 종목명이 바뀌면 행이 나뉜다. 바뀌었다가 원래 이름으로 돌아오면 별도 구간이 된다 (gaps and islands).
with daily as (
    select stock_code, trade_date, isin_code, stock_name, market
    from {{ ref('stg_krx__daily_price') }}
),

grouped as (
    select
        *,
        row_number() over (partition by stock_code order by trade_date)
          - row_number() over (partition by stock_code, isin_code, stock_name, market order by trade_date)
          as island
    from daily
),

islands as (
    select
        stock_code,
        isin_code,
        stock_name,
        market,
        min(trade_date) as first_trade_date,  -- 이 속성으로 처음 관측된 거래일
        max(trade_date) as last_trade_date    -- 이 속성으로 마지막 관측된 거래일 (포함)
    from grouped
    group by stock_code, isin_code, stock_name, market, island
)

select
    *,
    last_trade_date = max(last_trade_date) over (partition by stock_code) as is_latest
from islands
