-- 기준일마다 정확히 200종목이어야 한다 (기준일 시세가 일부만 수집됐으면 실패)
select rebalance_base_date, count(*) as n
from {{ ref('mart_universe_kospi200') }}
group by rebalance_base_date
having count(*) <> 200
