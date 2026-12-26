{{ config(tags=['streaming']) }}
-- 가격·수량은 양수, 체결 시각은 거래소가 보낸 시각보다 늦을 수 없음.
-- 받은 시각(received_at)과 비교하지 않는다: 절전 직후 우리 시계가 늦은 것은 체결 데이터의 오류가 아니다
-- (시계가 늦은 정도는 warn_upbit_clock_behind가 따로 본다).
select code, sequential_id, price, volume, traded_at, sent_at
from {{ ref('stg_upbit__trade') }}
where price <= 0
   or volume <= 0
   or traded_at > sent_at + interval '1 second'
