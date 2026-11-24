-- DART 공시 목록 (list.json의 list[] 원소 1건 = 1행)
-- 지우지 않고 쌓는다(append-only). 같은 날짜를 다시 받으면 새 batch_id로 또 들어온다.
-- 유니크 제약을 걸지 않는다: 중복도 "받은 그대로"의 일부이며, 중복 제거는 staging의 책임.
create table if not exists raw.dart_disclosure (
    batch_id        text        not null,      -- raw.ingestion_batch.batch_id
    target_date     date        not null,      -- 조회한 접수일 (bgn_de = end_de)
    payload         jsonb       not null,      -- API 원본 레코드 그대로
    request_params  jsonb       not null,      -- 요청 조건 (인증키는 제외)
    ingested_at     timestamptz not null default now(),
    -- 추적·조회용으로 payload에서 꺼낸 값. 생성 칼럼이라 payload와 어긋날 수 없다.
    -- 형 변환은 하지 않는다(문자열 그대로). 해석은 staging에서.
    rcept_no        text generated always as (payload ->> 'rcept_no') stored
);

create index if not exists dart_disclosure_date_batch_idx
    on raw.dart_disclosure (target_date, batch_id);
create index if not exists dart_disclosure_rcept_no_idx
    on raw.dart_disclosure (rcept_no);
