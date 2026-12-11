-- 수익률 계산 상태와 실제 반환 칼럼의 조합이 모순되지 않아야 한다.
select rcept_no, return_status, ret_1d, ret_5d
from {{ ref('mart_disclosure_reaction') }}
where (return_status = 'complete'
       and (ret_1d is null or ret_5d is null
            or market_ret_1d is null or market_ret_5d is null
            or abnormal_ret_1d is null or abnormal_ret_5d is null))
   or (return_status = 'partial'
       and (ret_1d is null or ret_5d is not null))
   or (return_status = 'pending'
       and (ret_1d is not null or ret_5d is not null))
