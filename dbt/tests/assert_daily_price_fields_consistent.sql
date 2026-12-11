-- staging이 거래 여부와 가격·거래량의 관계를 깨뜨리지 않아야 한다.
select stock_code, trade_date, has_trades, volume, open_price, high_price, low_price
from {{ ref('stg_krx__daily_price') }}
where (has_trades and (volume is null or volume <= 0))
   or (not has_trades and volume > 0)
   or (not has_trades and (open_price is not null or high_price is not null or low_price is not null))
