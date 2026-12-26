{{ config(materialized='view', post_hook=[]) }}
-- 검토 큐: 사람이 유형을 정해야 하는 보고서명. 공시가 많은 이름부터 보면 효과가 크다 (order by default_event_count desc).
-- 정한 결과는 seeds/disclosure_type_reviews.csv에 한 줄 적는다. 다음 dbt build에서 큐에서 사라지고 mart에 반영된다.
select
    c.report_base_nm,
    c.review_reason,
    c.jev_type,
    c.jev_probability,
    c.jev_second_type,
    c.jev_second_probability,
    count(*)                                          as event_count,
    count(case when e.is_default_event then 1 end)   as default_event_count,
    max(e.rcept_date)                                 as last_rcept_date
from {{ ref('int_report_classification') }} as c
join {{ ref('int_disclosure_events') }} as e
    on {{ byte_order('e.report_base_nm') }} = {{ byte_order('c.report_base_nm') }}
where c.review_reason is not null
group by 1, 2, 3, 4, 5, 6
