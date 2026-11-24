-- 금융위원회_주식시세정보 getStockPriceInfo_V2 (response.body.items.item[] 원소 1건 = 1행)
-- 모든 값이 문자열로 오며, 그대로 저장한다. 숫자·날짜 변환은 staging에서.
create table if not exists raw.daily_price (
    batch_id        text        not null,
    target_date     date        not null,      -- 요청한 basDt
    payload         jsonb       not null,
    request_params  jsonb       not null,
    ingested_at     timestamptz not null default now(),
    srtn_cd         text generated always as (payload ->> 'srtnCd') stored,  -- 단축코드
    bas_dt          text generated always as (payload ->> 'basDt')  stored   -- 기준일자 YYYYMMDD
);

create index if not exists daily_price_date_batch_idx
    on raw.daily_price (target_date, batch_id);
create index if not exists daily_price_key_idx
    on raw.daily_price (srtn_cd, bas_dt);
