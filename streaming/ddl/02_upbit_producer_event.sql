-- 프로듀서의 시작·끊긴 구간·유실 기록 (upbit.producer-event 토픽). Kafka 보관 기간(30일)이 지나도 남긴다.
create table if not exists raw.upbit_producer_event (
    payload         json        not null,
    kafka_partition int         not null,
    kafka_offset    bigint      not null,
    received_at     timestamptz not null,
    loaded_at       timestamptz not null default now(),
    event           text not null generated always as (payload ->> 'event') stored
);
