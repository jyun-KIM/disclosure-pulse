-- 시장 일간 수익률은 거래소 가격제한폭(±30%)을 넘을 수 없다. 넘으면 계산·데이터 오류.
select trade_date, market_return
from {{ ref('mart_market_return') }}
where abs(market_return) > 0.30
