{{ config(materialized='table', post_hook="{{ analyze_table(this) }}") }}
-- 뷰가 아니라 테이블인 이유: 뷰로 두면 Postgres가 1행으로 추정하고, 분류할 때 이름마다 이 계산을 처음부터 다시 했다
-- (이름 976개 × 0.7초 → 분류가 3초에서 125초로).
-- Jev의 답: 보고서명마다 가장 최근의 성공한 답 1개. 선택지 순서 실험(option_order <> 'base')은 뺀다.
-- 실패만 한 이름은 여기 없다 (raw.jev_classification에 이유가 남아 있다).
with ranked as (
    select
        *,
        row_number() over (partition by report_base_nm order by call_id desc) as rn
    from {{ source('raw', 'jev_classification') }}
    where status = 'success' and option_order = 'base'
),

answered as (
    select
        report_base_nm,
        {{ json_text('response', 'answers', 'disclosure_type', 'choice') }} as jev_type,
        response,
        {{ json_text('response', 'model') }} as model_version,
        cast({{ json_text('response', 'usage', 'input_tokens') }} as integer) as input_tokens,
        called_at
    from ranked
    where rn = 1
),

-- 선택지별 확률을 한 행씩 펴고 순위를 매긴다. 고른 선택지는 choice_order 0, 나머지는 확률이 높은 순서로 1, 2, …
options as (
    select
        a.report_base_nm,
        p.name,
        p.number as probability,
        case when p.name = a.jev_type then 0 else row_number() over (
            partition by a.report_base_nm, p.name = a.jev_type
            order by p.number desc, {{ byte_order('p.name') }}
        ) end as choice_order
    from answered as a
    cross join {{ json_number_pairs('a.response', ['answers', 'disclosure_type', 'probabilities'], 'p') }}
)

select
    a.report_base_nm,
    a.jev_type,
    -- 임계값은 confidence가 아니라 고른 선택지의 확률로 정한다 (공식 문서 권장)
    chosen.probability as jev_probability,
    second.name        as jev_second_type,
    second.probability as jev_second_probability,
    a.model_version,
    a.input_tokens,
    a.called_at
from answered as a
left join options as chosen on chosen.report_base_nm = a.report_base_nm and chosen.choice_order = 0
left join options as second on second.report_base_nm = a.report_base_nm and second.choice_order = 1
