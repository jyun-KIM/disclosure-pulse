-- 원천 API의 등락률(fltRt)과 기준가 기반으로 다시 계산한 수익률이 일치해야 한다.
-- fltRt는 소수 둘째 자리까지 반올림되므로 0.02%p(0.0002)만 허용한다.
select
    r.stock_code,
    r.trade_date,
    r.daily_return,
    p.change_rate_pct
from {{ ref('int_stock_daily_returns') }} as r
join {{ ref('stg_krx__daily_price') }} as p using (stock_code, trade_date)
where p.has_trades
  and p.change_rate_pct is not null
  and r.daily_return is not null
  and abs(r.daily_return - p.change_rate_pct / 100.0) > 0.0002
