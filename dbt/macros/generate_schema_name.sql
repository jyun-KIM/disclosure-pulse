{#
  dbt 기본 동작은 "<target 스키마>_<지정 스키마>"(예: staging_mart)로 이름을 만든다.
  이 프로젝트는 raw / staging / mart 스키마 이름을 그대로 쓰므로, 지정한 이름을 그대로 사용한다.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
