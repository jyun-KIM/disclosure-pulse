-- 분석 유니버스: KOSPI 200 근사. 공식 구성종목은 KRX 로그인이 필요해 자동화할 수 없다.
-- 규칙: 5월·11월 마지막 거래일 시가총액 상위 200개 보통주,
--       6월·12월 둘째 목요일(선물 만기) 다음 날부터 다음 정기 변경 전날까지 적용.
-- 실제 KOSPI 200은 업종 대표성·유동성·평균 시가총액을 함께 본다 → README에 "근사"로 명시.
with months as (
    -- 기준월의 마지막 거래일. 그 달 데이터가 끝까지 수집됐는지 보장하려고
    --  (1) 다음 달 이후 데이터가 있고 (2) 마지막 거래일이 월말 6일 이내인 달만 쓴다.
    select
        date_trunc('month', trade_date)::date as base_month,
        max(trade_date)                       as base_date
    from {{ ref('int_trading_days') }}
    where extract(month from trade_date) in (5, 11)
    group by 1
),

complete_months as (
    select m.*
    from months as m
    where m.base_date >= (m.base_month + interval '1 month' - interval '7 day')::date
      and exists (
          select 1 from {{ ref('int_trading_days') }} as t
          where t.trade_date >= (m.base_month + interval '1 month')::date
      )
),

schedule as (
    -- 적용 시작: 다음 달(6·12월) 둘째 목요일의 다음 날. 적용 끝: 그다음 반기 시작 전날.
    select
        base_date,
        {{ second_thursday_next_day("(base_month + interval '1 month')::date") }}  as effective_from,
        {{ second_thursday_next_day("(base_month + interval '7 month')::date") }} - 1 as effective_to
    from complete_months
),

candidates as (
    select
        s.base_date,
        s.effective_from,
        s.effective_to,
        p.stock_code,
        p.stock_name,
        p.market_cap,
        row_number() over (partition by s.base_date order by p.market_cap desc, p.stock_code) as cap_rank
    from schedule as s
    join {{ ref('stg_krx__daily_price') }} as p
        on p.trade_date = s.base_date
    where right(p.stock_code, 1) = '0'            -- 보통주 (우선주는 끝자리 5·7·9·K 등)
      and p.stock_name not like '%스팩%'
      and p.stock_name not like '%기업인수목적%'
      and p.stock_name not like '%리츠%'
)

select
    base_date as rebalance_base_date,
    effective_from,
    effective_to,
    stock_code,
    stock_name,
    market_cap,
    cap_rank
from candidates
where cap_rank <= 200
