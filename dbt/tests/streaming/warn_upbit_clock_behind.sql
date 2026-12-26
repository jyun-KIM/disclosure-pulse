{{ config(tags=['streaming'], severity='warn') }}
-- 거래소가 보낸 시각보다 5초 넘게 일찍 받은 것으로 기록된 체결 = 이 컴퓨터의 시계가 늦음 (절전 직후).
-- 데이터는 맞지만 received_at으로 시간을 재는 분석에는 쓰면 안 된다는 신호라 경고로 둔다.
select code, sequential_id, sent_at, received_at
from {{ ref('stg_upbit__trade') }}
where sent_at > received_at + interval '5 seconds'
