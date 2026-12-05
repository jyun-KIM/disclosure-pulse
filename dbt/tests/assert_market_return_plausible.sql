-- 시장 일간 수익률이 ±15%를 넘으면 계산 오류 의심 (KOSPI 일일 등락 제한 30%, 역대 최대 하락 약 -12%)
select trade_date, market_return
from {{ ref('mart_market_return') }}
where abs(market_return) > 0.15
