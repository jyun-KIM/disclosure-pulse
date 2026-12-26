-- raw 테이블에 넣을 수 없는 메시지. 여기로 빼지 않으면 그 메시지에서 컨슈머가 영원히 멈춘다.
create table if not exists raw.upbit_rejected (
    kafka_topic     text        not null,
    kafka_partition int         not null,
    kafka_offset    bigint      not null,
    value           bytea,
    error           text        not null,
    loaded_at       timestamptz not null default now()
);
