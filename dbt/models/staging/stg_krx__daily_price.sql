-- 일별 시세: 날짜별 선택 배치의 행을 형 변환. 1행 = 종목 × 거래일
-- API 값은 모두 문자열이다. 빈 문자열은 null로 바꾼 뒤 변환한다 (변환 실패는 조회 오류로 드러남).
with selected as (
    {{ selected_raw('daily_price') }}
),

typed as (
    select
        {{ parse_yyyymmdd(json_text('payload', 'basDt')) }} as trade_date,
        {{ json_text('payload', 'srtnCd') }} as stock_code,  -- 문자 포함 가능 (예: 00088K)
        {{ json_text('payload', 'isinCd') }} as isin_code,
        trim({{ json_text('payload', 'itmsNm') }}, ' ') as stock_name,
        {{ json_text('payload', 'mrktCtg') }} as market,
        cast(nullif({{ json_text('payload', 'mkp') }}, '') as bigint) as open_price,
        cast(nullif({{ json_text('payload', 'hipr') }}, '') as bigint) as high_price,
        cast(nullif({{ json_text('payload', 'lopr') }}, '') as bigint) as low_price,
        cast(nullif({{ json_text('payload', 'clpr') }}, '') as bigint) as close_price,
        cast(nullif({{ json_text('payload', 'vs') }}, '') as bigint) as price_change,
        cast(nullif({{ json_text('payload', 'fltRt') }}, '') as numeric) as change_rate_pct,
        cast(nullif({{ json_text('payload', 'trqu') }}, '') as bigint) as volume,
        cast(nullif({{ json_text('payload', 'trPrc') }}, '') as bigint) as trade_value,
        cast(nullif({{ json_text('payload', 'lstgStCnt') }}, '') as bigint) as listed_shares,
        cast(nullif({{ json_text('payload', 'mrktTotAmt') }}, '') as bigint) as market_cap,
        batch_id,
        ingested_at
    from selected
)

select
    trade_date,
    stock_code,
    isin_code,
    stock_name,
    market,
    -- 거래가 없던 날(거래정지 등) API는 시가·고가·저가를 0으로 준다. 0은 가격이 아니므로 null.
    -- 종가는 직전 종가가 그대로 들어온다.
    case when volume > 0 then open_price end as open_price,
    case when volume > 0 then high_price end as high_price,
    case when volume > 0 then low_price end as low_price,
    close_price,
    price_change,
    change_rate_pct,
    volume,
    trade_value,
    listed_shares,
    market_cap,
    volume > 0 as has_trades,
    batch_id,
    ingested_at
from typed
