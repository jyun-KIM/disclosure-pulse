{{ config(indexes=[{'columns': ['rcept_no'], 'unique': True}]) }}
-- 공시 이벤트: 유형 분류 + 이벤트 날짜(day 0). 첨부 정정(attachment)은 이벤트가 아니므로 제외.
--
-- 별도 테이블로 두는 이유: staging은 raw를 매번 다시 읽는 뷰라 실행 계획이 행 수를 1건으로 잘못 추정한다.
-- 이 추정 위에서 분류(공시 × 규칙)를 자기 조인으로 하면, 공시마다 전체 분류를 다시 계산하는 계획이 나와
-- 2년치(12만 건)에서 10분 넘게 걸렸다. 분류는 고유 이름별 테이블에서, day 0은 고유 접수일별 테이블에서 붙인다.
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
    c.disclosure_type,
    c.classification_method,
    -- Jev가 정한 유형에만 있다. 고른 유형의 확률(%). 룰과 사람의 결정은 확률이 아니므로 비워 둔다
    case when c.classification_method = 'jev' then cast(round(c.jev_probability * 100) as smallint) end
                                                                   as classification_confidence,
    d.report_base_nm like '%자회사의 주요경영사항%'                 as is_subsidiary_matter,
    d.disclosure_kind = 'original' and c.is_analysis_target
                                                                   as is_default_event,
    day0.trade_date                                                as event_date,
    day0.day_index                                                 as i0,
    day0.segment_id                                                as seg,
    -- day 0이 구간의 첫날이면 직전 거래일이 수집되지 않은 것 → 기준가 없음
    coalesce(day0.gap_days <= {{ var('max_trading_gap_days') }}, false)
                                                                   as has_base_day
from disclosures as d
join {{ ref('int_report_classification') }} as c
    on {{ byte_order('c.report_base_nm') }} = {{ byte_order('d.report_base_nm') }}
left join {{ ref('int_disclosure_day0') }} as first_day on first_day.rcept_date = d.rcept_date
left join {{ ref('int_trading_days') }} as day0 on day0.trade_date = first_day.trade_date
