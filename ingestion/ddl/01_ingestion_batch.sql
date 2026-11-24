-- 수집 1회(배치)마다 1행. "이 배치가 끝까지 성공했는가"를 기록한다.
-- staging은 대상 날짜별로 "가장 최근에 성공한 배치"만 골라 쓴다.
--   → 중간에 실패한 배치(3페이지 중 2페이지만 적재)가 최신으로 잘못 선택되는 것을 막는다.
--   → 0건 배치가 "API가 실제로 0건을 줬다"인지 "실패했다"인지 구분할 수 있다.
create table if not exists raw.ingestion_batch (
    batch_id         text        primary key,  -- 예: daily_price__2026-11-20__<Airflow run_id>
    source           text        not null,     -- 'dart_disclosure' | 'daily_price' | ...
    target_date      date        not null,     -- 어느 날짜의 데이터를 받으려 했는지
    status           text        not null default 'running'
                     check (status in ('running', 'success', 'failed')),
    api_total_count  integer,                  -- API가 알려준 전체 건수 (totalCount / total_count)
    loaded_count     integer,                  -- 실제로 raw에 넣은 건수
    started_at       timestamptz not null default now(),
    finished_at      timestamptz,
    error_message    text
);

create index if not exists ingestion_batch_source_date_idx
    on raw.ingestion_batch (source, target_date, status);
