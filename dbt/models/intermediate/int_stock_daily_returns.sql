-- 종목별 일간 수익률.
-- 종가 비율(오늘 종가 / 어제 종가)이 아니라 거래소 기준가 대비 등락(vs)으로 계산한다:
--   수익률 = vs / (종가 - vs),  (종가 - vs) = 거래소가 정한 그날의 기준가
-- 액면분할·무상증자·권리락 등으로 기준가가 조정된 날도 올바른 수익률이 나온다.
-- (검증: API 등락률 fltRt와 소수 둘째 자리까지 전 행 일치)
-- 전날 시세가 수집되지 않았어도 그날 수익률은 정확하다 (기준가를 거래소가 주므로).
select
    p.stock_code,
    p.trade_date,
    t.day_index,
    t.segment_id,
    p.price_change::numeric / nullif(p.close_price - p.price_change, 0) as daily_return,
    p.volume,
    p.market_cap
from {{ ref('stg_krx__daily_price') }} as p
join {{ ref('int_trading_days') }} as t using (trade_date)
