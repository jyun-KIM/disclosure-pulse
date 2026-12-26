{{ config(tags=['streaming']) }}
-- raw에 있는 체결(받은 것 + REST로 채운 것)은 모두 staging에 있어야 한다 (증분 처리가 빠뜨린 행이 있으면 실패)
-- 컨슈머가 지금도 적재 중이라, staging이 마지막으로 읽은 시점보다 1분 이상 앞선 행만 본다
select r.code, r.sequential_id
from (
    select code, sequential_id, loaded_at from {{ source('upbit', 'upbit_trade') }}
    union all
    select code, sequential_id, loaded_at from {{ source('upbit', 'upbit_trade_backfill') }}
) r
where r.loaded_at < (select max(loaded_at) from {{ ref('stg_upbit__trade') }}) - interval '1 minute'
  and not exists (
      select 1 from {{ ref('stg_upbit__trade') }} s
      where s.code = r.code and s.sequential_id = r.sequential_id
  )
