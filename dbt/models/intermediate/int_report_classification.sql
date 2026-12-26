{{ config(indexes=[{'columns': ['report_base_nm collate "C"'], 'unique': True}]) }}
-- 고유 보고서명 1개 = 1행: 어떤 유형인지.
--
-- 분류는 보고서명만 보고 정해진다. 공시 13만 건이 아니라 고유 이름 약 1천 개에서 한 번만 계산하고
-- 공시(int_disclosure_events)는 이름으로 붙인다.
--
-- 정하는 순서: 사람의 검토 > 룰 > Jev(확률이 임계값 이상) > 미분류
--   임계값(jev_min_probability)이 정해지지 않았으면 Jev의 답은 하나도 쓰지 않고 모두 검토 큐로 간다.
{% set none_type = '해당 유형 없음' %}
{% set min_probability = var('jev_min_probability') %}
with names as (
    select
        min(d.report_base_nm) as report_base_nm,
        -- '(자회사의 주요경영사항)'은 누구의 일인지 알리는 꼬리표다. 남겨 두면 규칙 '주요경영사항'에 걸려
        -- 내용과 상관없이 '기타 주요경영사항'이 된다
        {{ regex_replace_all('min(d.report_base_nm)', '\\s*\\((자회사|종속회사)의\\s*주요경영사항\\)', '') }} as rule_input
    from {{ ref('stg_dart__disclosure') }} as d
    where d.disclosure_kind <> 'attachment'
    group by {{ byte_order('d.report_base_nm') }}
),

-- 규칙표(seed)와 모두 대조해 처음 맞는 규칙의 우선순위를 찾는다 (이름 약 1천 개 × 규칙 30개).
first_match as (
    select
        min(n.report_base_nm) as report_base_nm,
        min(case when {{ regex_matches('n.rule_input', 'r.pattern') }} then r.priority end) as rule_priority
    from names as n
    cross join {{ ref('disclosure_type_rules') }} as r
    group by {{ byte_order('n.report_base_nm') }}
),

candidates as (
    select
        n.report_base_nm,
        human.disclosure_type                                       as human_type,
        rule.disclosure_type                                        as rule_type,
        jev.jev_type,
        jev.jev_probability,
        jev.jev_second_type,
        jev.jev_second_probability,
        coalesce(
            jev.jev_type <> '{{ none_type }}'
            and jev.jev_probability >= {{ min_probability if min_probability is not none else "cast('infinity' as " ~ dbt.type_float() ~ ")" }},
            false
        )                                                           as jev_accepted
    from first_match as n
    left join {{ ref('disclosure_type_reviews') }} as human
        on human.report_base_nm = n.report_base_nm
    left join {{ ref('disclosure_type_rules') }} as rule
        on rule.priority = n.rule_priority
    left join {{ ref('stg_jev__classification') }} as jev
        on jev.report_base_nm = n.report_base_nm
),

decided as (
    select
        *,
        case
            when human_type is not null then nullif(human_type, '{{ none_type }}')
            when rule_type is not null then rule_type
            when jev_accepted then jev_type
        end                                                         as decided_type,
        case
            when human_type is not null then 'human'
            when rule_type is not null then 'rule'
            when jev_accepted then 'jev'
            else 'unclassified'
        end                                                         as classification_method
    from candidates
)

select
    d.report_base_nm,
    coalesce(d.decided_type, '미분류')                              as disclosure_type,
    d.classification_method,
    d.human_type,
    d.rule_type,
    d.jev_type,
    d.jev_probability,
    d.jev_second_type,
    d.jev_second_probability,
    -- 사람이 봐야 하는 이유. 이미 정해졌거나 아직 Jev에 묻지 않았으면 비어 있다
    case
        when d.classification_method <> 'unclassified' or d.jev_type is null then null
        when d.jev_type = '{{ none_type }}' then 'no_matching_type'
        when {{ 'true' if min_probability is none else 'false' }} then 'threshold_not_set'
        else 'low_probability'
    end                                                             as review_reason,
    -- 분석 대상인지는 유형마다 정해져 있다 (규칙표). 유형이 없으면 대상으로 둔다
    coalesce(target.is_analysis_target, true)                       as is_analysis_target
from decided as d
left join (
    select disclosure_type, {{ all_true('is_analysis_target') }} as is_analysis_target
    from {{ ref('disclosure_type_rules') }}
    group by disclosure_type
) as target on target.disclosure_type = d.decided_type
