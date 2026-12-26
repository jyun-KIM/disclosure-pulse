-- 스트리밍 점검 기록. Airflow DAG streaming_monitor / streaming_reconcile이 적재한다.

-- 10분마다 1행: 지켜본 90초 동안의 처리량과 밀린 건수
create table if not exists raw.streaming_metric (
    measured_at     timestamptz not null default now(),
    watch_seconds   numeric     not null,
    produced        bigint,                   -- 지켜본 동안 Kafka에 새로 들어온 체결 (Kafka에 접속하지 못하면 null)
    produced_per_sec numeric,
    lag_start       bigint,                   -- 저장하지 못하고 밀린 건수 (지켜보기 시작할 때)
    lag_end         bigint,
    loaded          bigint      not null,     -- 직전 점검 이후 raw에 저장된 행
    dup_reread      bigint      not null,     -- 그중 컨슈머가 다시 읽어 생긴 중복 (Kafka 위치가 같음)
    dup_resent      bigint      not null,     -- 그중 프로듀서가 다시 보낸 중복 (체결 번호만 같음, 재연결 스냅샷 등)
    rejected        bigint      not null,     -- 직전 점검 이후 저장이 거부된 메시지
    problems        text[]      not null      -- 이상 종류. 비어 있으면 정상
);

-- REST 대조 1번 × 종목 = 1행. 구간이 겹치지 않고 이어지므로 합하면 전체 유실이 된다
create table if not exists raw.streaming_reconcile (
    window_from     timestamptz not null,
    window_to       timestamptz not null,
    code            text        not null,
    rest_count      bigint      not null,     -- 업비트 REST에 있는 체결
    missing         bigint      not null,     -- 그중 raw에 없는 체결
    causes          jsonb       not null,     -- 원인별 건수 {"gap": 3, "unexplained": 1}
    checked_at      timestamptz not null default now()
);
