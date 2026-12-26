{#
  Postgres와 BigQuery의 문법 차이를 이 파일에만 모은다. 모델은 한 벌이고, 여기서 DB에 맞는 문장이 만들어진다.
  - 이름이 postgres__ / default__로 시작하는 것이 Postgres용, bigquery__가 BigQuery용이다.
  - 두 DB에서 똑같이 도는 문법(cast, coalesce, bigint·numeric 타입 이름, right, 날짜 + 정수 등)은 매크로로 감싸지 않는다.
  - dbt가 이미 제공하는 것(dbt.dateadd, dbt.date_trunc, dbt.datediff, dbt.type_float)은 그대로 쓴다.
#}

{# JSON에서 값을 글자로 꺼낸다. 경로는 여러 단계일 수 있다: json_text('response', 'usage', 'input_tokens') #}
{% macro json_text(column) %}{{ return(adapter.dispatch('json_text')(column, varargs)) }}{% endmacro %}
{% macro default__json_text(column, path) %}({{ column }} #>> '{ {{- path | join(',') -}} }'){% endmacro %}
{% macro bigquery__json_text(column, path) %}json_value({{ column }}, '$.{{ path | join('.') }}'){% endmacro %}

{# {"이름": 숫자, ...} 꼴의 JSON을 (이름, 숫자) 여러 행으로 편다. from 절에서 cross join으로 쓴다.
   BigQuery의 json_keys는 공백·괄호가 든 이름을 큰따옴표로 감싸 주므로 떼고 쓴다. #}
{% macro json_number_pairs(column, path, alias) %}{{ return(adapter.dispatch('json_number_pairs')(column, path, alias)) }}{% endmacro %}
{% macro default__json_number_pairs(column, path, alias) -%}
    lateral (
        select p.key as name, cast(p.value as {{ dbt.type_float() }}) as number
        from jsonb_each_text({{ column }} #> '{ {{- path | join(',') -}} }') as p
    ) as {{ alias }}
{%- endmacro %}
{% macro bigquery__json_number_pairs(column, path, alias) -%}
    unnest(array(
        select as struct trim(k, '"') as name, float64({{ column }}.{{ path | join('.') }}[trim(k, '"')]) as number
        from unnest(json_keys({{ column }}.{{ path | join('.') }}, 1)) as k
    )) as {{ alias }}
{%- endmacro %}

{# 'YYYYMMDD' 글자를 날짜로. 형식이 틀리면 두 DB 모두 오류가 난다 #}
{% macro parse_yyyymmdd(text) %}{{ return(adapter.dispatch('parse_yyyymmdd')(text)) }}{% endmacro %}
{% macro default__parse_yyyymmdd(text) %}to_date({{ text }}, 'YYYYMMDD'){% endmacro %}
{% macro bigquery__parse_yyyymmdd(text) %}parse_date('%Y%m%d', {{ text }}){% endmacro %}

{# 월=1 … 일=7 #}
{% macro iso_day_of_week(day) %}{{ return(adapter.dispatch('iso_day_of_week')(day)) }}{% endmacro %}
{% macro default__iso_day_of_week(day) %}cast(extract(isodow from {{ day }}) as integer){% endmacro %}
{% macro bigquery__iso_day_of_week(day) %}(mod(extract(dayofweek from {{ day }}) + 5, 7) + 1){% endmacro %}

{# 정규식. 패턴은 따옴표 없이 넘긴다. BigQuery는 r'' 글자로 써야 역슬래시가 그대로 남는다 #}
{% macro regex_literal(pattern) %}{{ return(adapter.dispatch('regex_literal')(pattern)) }}{% endmacro %}
{% macro default__regex_literal(pattern) %}'{{ pattern }}'{% endmacro %}
{% macro bigquery__regex_literal(pattern) %}r'{{ pattern }}'{% endmacro %}

{# 맞는 부분을 모두 바꾼다 (Postgres는 'g'를 붙이지 않으면 첫 번째만 바꾼다) #}
{% macro regex_replace_all(text, pattern, replacement) %}{{ return(adapter.dispatch('regex_replace_all')(text, pattern, replacement)) }}{% endmacro %}
{% macro default__regex_replace_all(text, pattern, replacement) %}regexp_replace({{ text }}, {{ regex_literal(pattern) }}, '{{ replacement }}', 'g'){% endmacro %}
{% macro bigquery__regex_replace_all(text, pattern, replacement) %}regexp_replace({{ text }}, {{ regex_literal(pattern) }}, '{{ replacement }}'){% endmacro %}

{# 괄호로 묶은 첫 부분을 꺼낸다. 없으면 null #}
{% macro regex_first_group(text, pattern) %}{{ return(adapter.dispatch('regex_first_group')(text, pattern)) }}{% endmacro %}
{% macro default__regex_first_group(text, pattern) %}substring({{ text }} from {{ regex_literal(pattern) }}){% endmacro %}
{% macro bigquery__regex_first_group(text, pattern) %}regexp_extract({{ text }}, {{ regex_literal(pattern) }}){% endmacro %}

{# 칼럼에 든 패턴과 대조 (패턴이 표에 있을 때) #}
{% macro regex_matches(text, pattern_column) %}{{ return(adapter.dispatch('regex_matches')(text, pattern_column)) }}{% endmacro %}
{% macro default__regex_matches(text, pattern_column) %}{{ text }} ~ {{ pattern_column }}{% endmacro %}
{% macro bigquery__regex_matches(text, pattern_column) %}regexp_contains({{ text }}, {{ pattern_column }}){% endmacro %}

{# 글자를 언어별 정렬 규칙이 아니라 바이트로 비교한다. Postgres에서 한글 이름 조인이 55초 → 10초가 된다. BigQuery는 원래 바이트로 비교한다 #}
{% macro byte_order(column) %}{{ return(adapter.dispatch('byte_order')(column)) }}{% endmacro %}
{% macro default__byte_order(column) %}{{ column }} collate "C"{% endmacro %}
{% macro bigquery__byte_order(column) %}{{ column }}{% endmacro %}

{# 묶음 안의 참/거짓을 모은다: 모두 참인가 / 하나라도 참인가 #}
{% macro all_true(condition) %}(min(case when {{ condition }} then 1 else 0 end) = 1){% endmacro %}
{% macro any_true(condition) %}(max(case when {{ condition }} then 1 else 0 end) = 1){% endmacro %}

{# 만든 직후 통계 수집. BigQuery는 통계를 스스로 관리하므로 하지 않는다 #}
{% macro analyze_table(relation) %}{% if target.type == 'postgres' %}analyze {{ relation }}{% endif %}{% endmacro %}

{# 유닛 테스트의 가짜 입력에 JSON을 글자로 적을 수 있게 한다. dbt-bigquery 1.12.5는 cast('…' as json)을 만드는데
   BigQuery에 그런 변환이 없다. JSON이 아니면 원래 매크로를 그대로 쓴다 #}
{% macro bigquery__safe_cast(field, type) -%}
{%- if type | lower == 'json' and field is string -%}
    parse_json({{ field }})
{%- else -%}
    {{ dbt.bigquery__safe_cast(field, type) }}
{%- endif -%}
{%- endmacro %}
