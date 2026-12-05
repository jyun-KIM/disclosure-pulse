-- 시장 수익률 (KOSPI 지수 근사): 수집한 KOSPI 전 종목의 시가총액 가중 일간 수익률.
-- 가중치는 전일 시가총액 = 오늘 시가총액 / (1 + 오늘 수익률). 상장주식수가 그날 바뀌지 않았다고 가정.
-- 실제 KOSPI는 유동주식 비율 등을 반영하므로 근사치다.
select
    trade_date,
    day_index,
    segment_id,
    sum(market_cap / (1 + daily_return) * daily_return)
        / nullif(sum(market_cap / (1 + daily_return)), 0)  as market_return,
    count(*)                                               as stock_count
from {{ ref('int_stock_daily_returns') }}
where daily_return is not null
  and market_cap > 0
group by trade_date, day_index, segment_id
