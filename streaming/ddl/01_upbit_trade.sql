-- 업비트 체결 원본 (Kafka 메시지 1건 = 1행). streaming/upbit_consumer.py가 시작할 때 적용한다.
-- 지우지 않고 쌓는다. 중복도 그대로 들어오며, 중복 제거는 staging의 책임이라 유니크 제약을 걸지 않는다.
create schema if not exists raw;

create table if not exists raw.upbit_trade (
    payload         json        not null,      -- 받은 메시지 그대로. jsonb와 달리 글자 하나까지 보존
    kafka_partition int         not null,
    kafka_offset    bigint      not null,      -- 같은 (파티션, 위치)가 두 번 → 컨슈머가 다시 읽음 / 위치가 다름 → 프로듀서가 두 번 보냄(재연결 스냅샷 등)
    received_at     timestamptz not null,      -- 프로듀서가 웹소켓에서 받은 시각
    loaded_at       timestamptz not null default now(),
    -- payload에서 꺼낸 값. 생성 칼럼이라 payload와 어긋날 수 없고, 없거나 숫자가 아니면 적재가 거부된다.
    code            text   not null generated always as (payload ->> 'code') stored,
    sequential_id   bigint not null generated always as ((payload ->> 'sequential_id')::bigint) stored
);

create index if not exists upbit_trade_key_idx on raw.upbit_trade (code, sequential_id);
-- 쌓이는 순서 = 시간 순서라 아주 작은 BRIN 인덱스로 충분 (staging 증분 처리용)
create index if not exists upbit_trade_loaded_at_idx on raw.upbit_trade using brin (loaded_at);

-- 재생 도구(tools/)가 만든 데이터. 실제 데이터와 섞이지 않게 분리하고, 실험마다 비워도 된다.
create table if not exists raw.upbit_trade_replay (like raw.upbit_trade including all);

-- 받은 시각으로 구간을 찾을 때 (프로듀서 재시작 전후의 마지막·첫 체결)
create index if not exists upbit_trade_received_at_idx on raw.upbit_trade (received_at);
