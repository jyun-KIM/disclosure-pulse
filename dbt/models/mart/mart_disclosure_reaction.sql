-- 공시 1건 = 1행: 공시 유형과 공시 후 주가 반응.
--
-- 이벤트 날짜 (DART 목록에는 접수 시각이 없음)
--   day 0  = 접수일 당일 또는 그 이후 첫 거래일
--   day -1 = day 0 직전 거래일 (수익률 기준: 이날 종가)
--   1일 수익률 = day -1 종가 → day +1 종가 (day 0, +1 두 날의 일간 수익률 누적)
--   5일 수익률 = day -1 종가 → day +5 종가 (day 0 ~ +5 여섯 날 누적)
--   장중 공시든 장 마감 후 공시든 반응이 창 안에 들어간다.
--
-- 초과 수익률 = 종목 누적 수익률 - 시장(시가총액 가중) 누적 수익률
-- 거래량 비율 = day 0 ~ +1 평균 거래량 / day -20 ~ -1 평균 거래량
--
-- 창에 필요한 거래일이 아직 오지 않았으면 비워 두고, 매일 다시 만들어지며 채워진다.
-- 첨부 정정(attachment)은 이벤트가 아니므로 제외한다.
{% set max_window = 5 %}
{% set volume_baseline_days = 20 %}

with disclosures as (
    select *
    from {{ ref('stg_dart__disclosure') }}
    where disclosure_kind <> 'attachment'
),

classified as (
    -- 규칙표(seed)를 우선순위 순으로 대조해 처음 맞는 유형 하나
    select distinct on (d.rcept_no)
        d.rcept_no,
        r.disclosure_type,
        r.is_analysis_target
    from disclosures as d
    left join {{ ref('disclosure_type_rules') }} as r
        on d.report_base_nm ~ r.pattern
    order by d.rcept_no, r.priority nulls last
),

calendar_bounds as (
    select max(day_index) as max_day_index
    from {{ ref('int_trading_days') }}
),

events as (
    select
        d.rcept_no,
        d.rcept_date,
        d.corp_code,
        d.corp_name,
        d.stock_code,
        d.report_nm,
        d.report_base_nm,
        d.disclosure_kind,
        coalesce(c.disclosure_type, '미분류')                         as disclosure_type,
        case when c.disclosure_type is null then 'unclassified' else 'rule' end
                                                                      as classification_method,
        d.report_base_nm like '%자회사의 주요경영사항%'                as is_subsidiary_matter,
        d.disclosure_kind = 'original' and coalesce(c.is_analysis_target, true)
                                                                      as is_default_event,
        day0.trade_date                                               as event_date,
        day0.day_index                                                as event_day_index,
        day0.segment_id                                               as event_segment_id,
        -- day 0이 구간의 첫날이면 직전 거래일이 수집되지 않은 것 → 기준가 없음
        day0.gap_days is not null and day0.gap_days <= {{ var('max_trading_gap_days') }}
                                                                      as has_base_day
    from disclosures as d
    join classified as c using (rcept_no)
    left join lateral (
        select t.trade_date, t.day_index, t.segment_id, t.gap_days
        from {{ ref('int_trading_days') }} as t
        where t.trade_date >= d.rcept_date
        order by t.trade_date
        limit 1
    ) as day0 on true
),

window_days as (
    -- 이벤트별로 창의 각 거래일이 수집 구간 안에 있는지 (구간을 넘으면 빠진 날이 있다는 뜻)
    select
        e.rcept_no,
        count(*) filter (where t.day_index <= e.event_day_index + 1)                       as cal_days_1d,
        count(*)                                                                           as cal_days_5d
    from events as e
    join {{ ref('int_trading_days') }} as t
        on t.day_index between e.event_day_index and e.event_day_index + {{ max_window }}
       and t.segment_id = e.event_segment_id
    group by e.rcept_no
),

stock_window as (
    select
        e.rcept_no,
        count(*) filter (where r.day_index <= e.event_day_index + 1)                       as stock_days_1d,
        count(*) filter (where r.day_index <= e.event_day_index + {{ max_window }})        as stock_days_5d,
        exp(sum(ln(1 + r.daily_return)) filter (where r.day_index <= e.event_day_index + 1)) - 1
                                                                                           as cum_ret_1d,
        exp(sum(ln(1 + r.daily_return)) filter (where r.day_index <= e.event_day_index + {{ max_window }})) - 1
                                                                                           as cum_ret_5d,
        avg(r.volume) filter (where r.day_index <= e.event_day_index + 1)                  as event_avg_volume
    from events as e
    join {{ ref('int_stock_daily_returns') }} as r
        on r.stock_code = e.stock_code
       and r.day_index between e.event_day_index and e.event_day_index + {{ max_window }}
       and r.segment_id = e.event_segment_id
    group by e.rcept_no
),

market_window as (
    select
        e.rcept_no,
        exp(sum(ln(1 + m.market_return)) filter (where m.day_index <= e.event_day_index + 1)) - 1
                                                                                           as mkt_ret_1d,
        exp(sum(ln(1 + m.market_return))) - 1                                             as mkt_ret_5d
    from events as e
    join {{ ref('mart_market_return') }} as m
        on m.day_index between e.event_day_index and e.event_day_index + {{ max_window }}
       and m.segment_id = e.event_segment_id
    group by e.rcept_no
),

volume_baseline as (
    select
        e.rcept_no,
        count(*)       as baseline_days,
        avg(r.volume)  as baseline_avg_volume
    from events as e
    join {{ ref('int_stock_daily_returns') }} as r
        on r.stock_code = e.stock_code
       and r.day_index between e.event_day_index - {{ volume_baseline_days }} and e.event_day_index - 1
       and r.segment_id = e.event_segment_id
    group by e.rcept_no
),

universe as (
    select
        e.rcept_no,
        bool_or(u.stock_code = e.stock_code) as in_universe,
        count(*) > 0                         as universe_defined
    from events as e
    join (select distinct rebalance_base_date, effective_from, effective_to from {{ ref('mart_universe_kospi200') }}) as r
        on e.event_date between r.effective_from and r.effective_to
    left join {{ ref('mart_universe_kospi200') }} as u
        on u.rebalance_base_date = r.rebalance_base_date
       and u.stock_code = e.stock_code
    group by e.rcept_no
),

priced_stocks as (
    select distinct stock_code from {{ ref('stg_krx__daily_price') }}
),

joined as (
    select
        e.*,
        b.max_day_index,
        w.cal_days_1d,
        w.cal_days_5d,
        s.stock_days_1d,
        s.stock_days_5d,
        s.cum_ret_1d,
        s.cum_ret_5d,
        s.event_avg_volume,
        m.mkt_ret_1d,
        m.mkt_ret_5d,
        v.baseline_days,
        v.baseline_avg_volume,
        case when un.universe_defined then coalesce(un.in_universe, false) end as in_universe,
        ps.stock_code is not null as has_price_data
    from events as e
    cross join calendar_bounds as b
    left join window_days as w using (rcept_no)
    left join stock_window as s using (rcept_no)
    left join market_window as m using (rcept_no)
    left join volume_baseline as v using (rcept_no)
    left join universe as un using (rcept_no)
    left join priced_stocks as ps on ps.stock_code = e.stock_code
),

judged as (
    select
        *,
        -- 창이 다 찼는지: 달력상 필요한 거래일이 수집 구간 안에 다 있고, 종목 시세도 그날들에 다 있음
        has_base_day and cal_days_1d = 2 and stock_days_1d = 2                              as ok_1d,
        has_base_day and cal_days_5d = {{ max_window + 1 }} and stock_days_5d = {{ max_window + 1 }} as ok_5d,
        -- 마지막 수집일을 넘어가는 창 → 아직 오지 않음 (나중에 채워짐)
        event_date is null or event_day_index + 1 > max_day_index                          as pending_1d,
        event_date is null or event_day_index + {{ max_window }} > max_day_index           as pending_5d
    from joined
)

select
    rcept_no,
    rcept_date,
    corp_code,
    corp_name,
    stock_code,
    report_nm,
    report_base_nm,
    disclosure_kind,
    disclosure_type,
    classification_method,
    null::smallint                                           as classification_confidence,  -- 5단계(Jev)에서 채움
    is_subsidiary_matter,
    is_default_event,
    in_universe,
    event_date,
    case when ok_1d then cum_ret_1d end                      as ret_1d,
    case when ok_5d then cum_ret_5d end                      as ret_5d,
    case when ok_1d then mkt_ret_1d end                      as market_ret_1d,
    case when ok_5d then mkt_ret_5d end                      as market_ret_5d,
    case when ok_1d then cum_ret_1d - mkt_ret_1d end         as abnormal_ret_1d,
    case when ok_5d then cum_ret_5d - mkt_ret_5d end         as abnormal_ret_5d,
    case
        when ok_1d and baseline_days = {{ volume_baseline_days }} and baseline_avg_volume > 0
        then event_avg_volume / baseline_avg_volume
    end                                                      as volume_ratio,
    case
        when not has_price_data            then 'no_price'      -- 시세 수집 대상이 아닌 종목
        when ok_5d                         then 'complete'
        when ok_1d and pending_5d          then 'partial'       -- 1일만 계산, 5일은 아직
        when pending_1d                    then 'pending'       -- 아직 창이 오지 않음
        -- 직전 거래일이나 창 안의 거래일이 수집되지 않은 기간에 걸림 (백필하면 풀림)
        when not has_base_day
          or coalesce(cal_days_1d, 0) < 2
          or (coalesce(cal_days_5d, 0) < {{ max_window + 1 }} and not pending_5d)
                                           then 'data_gap'
        else 'missing_days'                                     -- 거래일은 다 있는데 종목 시세가 빠진 날 (상장폐지 등)
    end                                                      as return_status
from judged
