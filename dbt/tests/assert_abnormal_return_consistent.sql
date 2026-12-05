-- 초과 수익률 = 종목 수익률 - 시장 수익률 (계산 일관성)
select rcept_no
from {{ ref('mart_disclosure_reaction') }}
where abs(abnormal_ret_1d - (ret_1d - market_ret_1d)) > 1e-12
   or abs(abnormal_ret_5d - (ret_5d - market_ret_5d)) > 1e-12
   or (ret_5d is not null and return_status <> 'complete')
