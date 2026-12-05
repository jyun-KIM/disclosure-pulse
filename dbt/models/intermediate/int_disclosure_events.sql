{{ config(indexes=[{'columns': ['rcept_no'], 'unique': True}]) }}
-- 공시 이벤트: 유형 분류 + 이벤트 날짜(day 0). 첨부 정정(attachment)은 이벤트가 아니므로 제외.
--
-- 별도 테이블로 두는 이유: staging은 raw를 매번 다시 읽는 뷰라 실행 계획이 행 수를 1건으로 잘못 추정한다.
-- 이 추정 위에서 분류(공시 × 규칙)를 자기 조인으로 하면, 공시마다 전체 분류를 다시 계산하는 계획이 나와
-- 2년치(12만 건)에서 10분 넘게 걸렸다. 공시마다 lateral로 규칙·거래일을 찾으면 공시 수에 비례한다.
with disclosures as (
    select *
    from {{ ref('stg_dart__disclosure') }}
    where disclosure_kind <> 'attachment'
)

select
    d.rcept_no,
    d.rcept_date,
    d.corp_code,
    d.corp_name,
    d.stock_code,
    d.report_nm,
    d.report_base_nm,
    d.disclosure_kind,
    coalesce(rule.disclosure_type, '미분류')                       as disclosure_type,
    case when rule.disclosure_type is null then 'unclassified' else 'rule' end
                                                                   as classification_method,
    d.report_base_nm like '%자회사의 주요경영사항%'                 as is_subsidiary_matter,
    d.disclosure_kind = 'original' and coalesce(rule.is_analysis_target, true)
                                                                   as is_default_event,
    day0.trade_date                                                as event_date,
    day0.day_index                                                 as i0,
    day0.segment_id                                                as seg,
    -- day 0이 구간의 첫날이면 직전 거래일이 수집되지 않은 것 → 기준가 없음
    coalesce(day0.gap_days <= {{ var('max_trading_gap_days') }}, false)
                                                                   as has_base_day
from disclosures as d
-- 규칙표(seed)를 우선순위 순으로 대조해 처음 맞는 유형 하나
left join lateral (
    select r.disclosure_type, r.is_analysis_target
    from {{ ref('disclosure_type_rules') }} as r
    where d.report_base_nm ~ r.pattern
    order by r.priority
    limit 1
) as rule on true
-- day 0 = 접수일 당일 또는 그 이후 첫 거래일
left join lateral (
    select t.trade_date, t.day_index, t.segment_id, t.gap_days
    from {{ ref('int_trading_days') }} as t
    where t.trade_date >= d.rcept_date
    order by t.trade_date
    limit 1
) as day0 on true
