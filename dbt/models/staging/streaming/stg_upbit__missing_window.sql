{{ config(materialized='view') }}
-- 체결을 못 받았을 수 있는 구간. 1행 = 구간 하나. 시각은 모두 **거래소가 메시지를 보낸 시각**이다.
-- 우리 시계(received_at)를 쓰지 않는 이유: 맥이 절전에서 깨어난 직후 Docker VM의 시계가 최대 몇 시간 늦다.
-- 그 시계로 구간을 재면 2시간 비어 있던 구간이 10초로 기록된다 (docs/incidents/2026-12-stage4-failure-tests.md).
with events as (
    -- 컨슈머가 다시 읽어 생긴 중복 제거 (파티션이 1개라 위치만으로 구분된다)
    select distinct on (kafka_offset)
        kafka_offset,
        event,
        payload,
        payload ->> 'instance'                                      as instance,
        to_timestamp((payload ->> 'at_ms')::bigint / 1000.0)            as at_local,
        to_timestamp((payload ->> 'from_ms')::bigint / 1000.0)          as from_local,
        to_timestamp((payload ->> 'to_ms')::bigint / 1000.0)            as to_local,
        to_timestamp((payload ->> 'first_ms')::bigint / 1000.0)         as first_local,
        to_timestamp((payload ->> 'from_exchange_ms')::bigint / 1000.0)  as from_exchange,
        to_timestamp((payload ->> 'to_exchange_ms')::bigint / 1000.0)    as to_exchange,
        to_timestamp((payload ->> 'first_exchange_ms')::bigint / 1000.0) as first_exchange
    from {{ source('upbit', 'upbit_producer_event') }}
    order by kafka_offset
),

boundaries as (
    -- 프로듀서가 직접 알려 준 구간: 웹소켓 끊김(gap), Kafka에 넣지 못해 버림(loss)
    select event as cause, from_local, to_local, from_exchange, to_exchange, payload ->> 'reason' as reason
    from events
    where event in ('gap', 'loss')

    union all

    -- 프로세스가 새로 시작(restart): 새 프로세스가 첫 실시간 체결을 받은 시각에서 끝난다.
    -- 시작 구간은 그 직전에 **누구든** 받은 마지막 체결이다. 겹쳐 띄우면 옛 프로세스가 받고 있었으므로 구간이 거의 0이 된다.
    select 'restart', r.first_local, r.first_local, null, r.first_exchange, null
    from events r
    where r.event = 'ready'

    union all

    -- ready를 남기기 전(2026-12-25 이전)의 시작: 시작 시각 앞뒤의 체결로 어림한다
    select 'restart', s.at_local, s.at_local, null, null, null
    from events s
    where s.event = 'start' and s.instance is null
)

-- 거래소 시각이 없는 기록은 raw에서 찾는다: 우리 시계로 그 직전에 받은 / 그 뒤 처음 받은 실시간 체결의 거래소 시각.
-- 스냅샷은 재연결 때 오는 과거 체결이라 뺀다.
select
    b.cause,
    coalesce(b.from_exchange, before_gap.sent_at)          as started_at,
    coalesce(b.to_exchange, after_gap.sent_at, now())      as ended_at,
    b.reason
from boundaries b
left join lateral (
    select to_timestamp((t.payload ->> 'timestamp')::bigint / 1000.0) as sent_at
    from {{ source('upbit', 'upbit_trade') }} t
    where t.received_at <= b.from_local
      and (b.cause <> 'restart' or t.received_at < b.from_local)
      and t.payload ->> 'stream_type' = 'REALTIME'
    order by t.received_at desc
    limit 1
) before_gap on b.from_exchange is null
left join lateral (
    select to_timestamp((t.payload ->> 'timestamp')::bigint / 1000.0) as sent_at
    from {{ source('upbit', 'upbit_trade') }} t
    where t.received_at >= b.to_local
      and t.payload ->> 'stream_type' = 'REALTIME'
    order by t.received_at
    limit 1
) after_gap on b.to_exchange is null
where coalesce(b.from_exchange, before_gap.sent_at) is not null  -- 맨 처음 시작은 빠진 구간이 아님
