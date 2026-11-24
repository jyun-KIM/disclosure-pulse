{#
  raw는 지우지 않고 쌓으므로(append-only) 같은 날짜가 여러 배치로 들어 있을 수 있다.
  대상 날짜별로 "가장 최근에 성공했고 0건이 아닌 배치"의 행만 고른다.
  - 실패 배치: 행이 없거나 일부만 있을 수 있음 → 제외
  - 0건 배치: 휴장 확인이거나 아직 미공개 → 이전 정상 배치를 가리지 않게 제외
  Postgres에는 qualify가 없으므로 서브쿼리로 순위를 매긴다.
#}
{% macro selected_raw(source_name) %}
select r.*
from {{ source('raw', source_name) }} as r
join (
    select target_date, batch_id
    from (
        select
            target_date,
            batch_id,
            row_number() over (
                partition by target_date
                order by finished_at desc, batch_id desc
            ) as rn
        from {{ source('raw', 'ingestion_batch') }}
        where source = '{{ source_name }}'
          and status = 'success'
          and loaded_count > 0
    ) as ranked
    where rn = 1
) as latest using (target_date, batch_id)
{% endmacro %}
