-- DART 공시: 날짜별 선택 배치의 행을 정리하고 정정 종류를 분류. 1행 = 접수번호
-- 정정공시는 원공시와 짝짓지 않는다 (보고서명 짝짓기 실측 오연결 31%, docs/data-model.md).
-- 보고서명 앞 접두어로 종류만 나눈다. 접두어 → 종류 표는 seeds/dart_report_prefix.csv
with selected as (
    {{ selected_raw('dart_disclosure') }}
),

cleaned as (
    select
        rcept_no,
        -- API는 보고서명 끝에 공백을 채워 보낸다. 앞뒤 공백 제거 + 연속 공백 하나로
        regexp_replace(trim(payload ->> 'report_nm'), '\s+', ' ', 'g') as report_nm,
        payload,
        batch_id,
        ingested_at
    from selected
),

split as (
    select
        *,
        substring(report_nm from '^\[([^]]+)\]')                       as report_prefix,
        trim(regexp_replace(report_nm, '^(\[[^]]+\]\s*)+', ''))        as report_base_nm
    from cleaned
)

select
    s.rcept_no,
    to_date(s.payload ->> 'rcept_dt', 'YYYYMMDD')     as rcept_date,  -- 접수 날짜만 있고 시각은 없음
    s.payload ->> 'corp_code'                         as corp_code,
    trim(s.payload ->> 'corp_name')                   as corp_name,
    nullif(trim(s.payload ->> 'stock_code'), '')      as stock_code,
    s.payload ->> 'corp_cls'                          as corp_cls,
    s.report_nm,
    s.report_prefix,
    s.report_base_nm,
    case
        when s.report_prefix is null then 'original'
        else coalesce(p.disclosure_kind, 'unknown')   -- 처음 보는 접두어 → dbt 테스트가 경고
    end                                               as disclosure_kind,
    trim(s.payload ->> 'flr_nm')                      as filer_name,
    -- 비고. '정'은 "받은 시점 기준 이후 정정됨"이라 나중에 바뀔 수 있어 참고용
    nullif(s.payload ->> 'rm', '')                    as remark,
    s.batch_id,
    s.ingested_at
from split as s
left join {{ ref('dart_report_prefix') }} as p
    on s.report_prefix = p.report_prefix
