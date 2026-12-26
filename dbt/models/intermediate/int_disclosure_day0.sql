{{ config(indexes=[{'columns': ['rcept_date'], 'unique': True}]) }}
-- 접수일 1개 = 1행: 그날 또는 그 이후 첫 거래일(day 0). 아직 오지 않았으면 행이 없다.
--
-- 공시마다 찾지 않고 고유 접수일(약 750일)에서 한 번만 찾아 테이블로 둔다.
--   - 공시마다 찾는 lateral은 BigQuery가 지원하지 않는다.
--   - 이 계산을 int_disclosure_events 안에 두면 Postgres가 공시마다 다시 계산한다: staging 뷰를 1행으로 추정하기 때문이다
--. 테이블이면 행 수와 인덱스를 알고 계획을 세운다.
select
    r.rcept_date,
    min(t.trade_date) as trade_date
from (select distinct rcept_date from {{ ref('stg_dart__disclosure') }}) as r
join {{ ref('int_trading_days') }} as t
    on t.trade_date >= r.rcept_date
group by r.rcept_date
