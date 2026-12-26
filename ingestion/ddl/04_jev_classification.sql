-- Jev에 물은 것 1번 = 1행. 성공·실패 모두 지우지 않고 쌓는다.
-- 공시 분류의 근거를 나중에 다시 볼 수 있게 보낸 내용과 받은 내용을 그대로 둔다.
create table if not exists raw.jev_classification (
    call_id          bigint generated always as identity primary key,
    report_base_nm   text        not null,      -- 물어본 보고서명
    request_hash     text        not null,      -- 보낸 내용 전체의 지문. 같은 질문을 다시 하지 않는 데 쓴다
    option_order     text        not null,      -- 'base' = 운영. 그 밖은 선택지 순서 실험
    status           text        not null check (status in ('success', 'failed')),
    request          json        not null,      -- 보낸 내용 그대로. jsonb는 선택지 순서를 잃어버려 json으로 둔다
    response         jsonb,                     -- 받은 내용 그대로 (선택지별 확률, 토큰 수, 실제 모델 버전)
    http_status      integer,
    error_message    text,
    latency_ms       integer,
    called_at        timestamptz not null default now()
);

create index if not exists jev_classification_name_idx
    on raw.jev_classification (report_base_nm, request_hash);
