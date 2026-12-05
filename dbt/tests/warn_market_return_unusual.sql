{{ config(severity='warn') }}
-- 시장 일간 수익률이 ±15%를 넘는 날은 이례적이므로 경고로 표시해 원인을 확인한다.
-- (실제 사례: 2026-07-31 +18.1%, 삼성전자 +26.8%·SK하이닉스 +29.95% — 원천 데이터 확인 결과 정상)
-- 확인이 끝난 날은 아래 목록에 넣어 경고에서 뺀다.
select trade_date, market_return
from {{ ref('mart_market_return') }}
where abs(market_return) > 0.15
  and trade_date not in ('2026-07-31')
