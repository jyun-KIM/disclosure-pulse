-- 시장 수익률 모델의 파생 칼럼과 기본 칼럼이 같은 계산을 가리켜야 한다.
select trade_date, market_return, log_market_return, stock_count
from {{ ref('mart_market_return') }}
where stock_count <= 0
   or market_return <= -1
   or abs(log_market_return - ln(1 + market_return)) > 1e-12
