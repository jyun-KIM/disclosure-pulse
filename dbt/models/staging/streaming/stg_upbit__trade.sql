{{ config(
    materialized='incremental',
    incremental_strategy='append',
    full_refresh=false,
    indexes=[{'columns': ['code', 'sequential_id']}, {'columns': ['traded_at']}]
) }}
-- full_refresh=false: raw는 14일 뒤 지우므로(tools/prune_raw.py) 다시 만들면 오래된 체결이 사라진다. --full-refresh를 붙여도 무시된다.
-- 업비트 체결. 1행 = (종목, 체결 번호). 중복은 먼저 받은 것 하나만 남긴다.
-- 체결은 한 번 생기면 바뀌지 않으므로, 배치 데이터와 달리 새로 들어온 행만 더하는 증분 방식이 안전하다.
-- 웹소켓으로 받은 것(websocket)과 유실을 REST로 채운 것(rest)을 합치고, 어느 쪽인지 source로 남긴다.
with received as (
    select
        code,
        sequential_id,
        to_timestamp((payload ->> 'trade_timestamp')::bigint / 1000.0) as traded_at,
        payload,
        'websocket'                                                  as source,
        payload ->> 'stream_type'                                    as stream_type,
        to_timestamp((payload ->> 'timestamp')::bigint / 1000.0)       as sent_at,
        received_at,
        loaded_at,
        kafka_partition,
        kafka_offset
    from {{ source('upbit', 'upbit_trade') }}

    union all

    select
        code,
        sequential_id,
        to_timestamp((payload ->> 'timestamp')::bigint / 1000.0),  -- REST의 timestamp는 체결 시각이다
        payload,
        'rest',
        null, null, null,
        loaded_at,
        null, null
    from {{ source('upbit', 'upbit_trade_backfill') }}
),

new_rows as (
    select *
    from received r
    {% if is_incremental() %}
    -- 컨슈머가 여러 대면 loaded_at 순서와 커밋 순서가 다를 수 있어 10분 겹쳐 읽고, 이미 있는 것은 아래에서 뺀다
    where r.loaded_at > (select coalesce(max(loaded_at), '-infinity') from {{ this }}) - interval '10 minutes'
      and not exists (
          select 1 from {{ this }} t where t.code = r.code and t.sequential_id = r.sequential_id
      )
    {% endif %}
),

deduplicated as (  -- 웹소켓으로 받은 것이 있으면 그쪽을 쓴다 (받은 시각이 있음)
    select distinct on (code, sequential_id) *
    from new_rows
    order by code, sequential_id, received_at nulls last, kafka_offset
)

select
    code,
    sequential_id,                                 -- 고유하지만 체결 순서를 보장하지 않음
    traded_at,                                     -- 순서는 이 시각 기준
    (payload ->> 'trade_price')::numeric  as price,
    (payload ->> 'trade_volume')::numeric as volume,
    payload ->> 'ask_bid'                 as ask_bid,
    source,
    stream_type,
    sent_at,                                       -- 거래소가 메시지를 보낸 시각 (REST로 채운 것은 없음)
    received_at,                                   -- 우리가 받은 시각. 절전 직후에는 우리 시계가 늦어 틀릴 수 있다
    loaded_at,
    kafka_partition,
    kafka_offset
from deduplicated
