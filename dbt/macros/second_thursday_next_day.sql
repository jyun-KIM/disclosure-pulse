{# 주어진 달(그 달 1일 date 식)의 둘째 목요일 다음 날. KOSPI 200 정기 변경 적용일(선물 만기 다음 날) 근사 #}
{% macro second_thursday_next_day(month_start) %}
    ({{ month_start }} + mod(4 - {{ iso_day_of_week(month_start) }} + 7, 7) + 7 + 1)
{% endmacro %}
{# 날짜에 개월 수를 더한 날짜 #}
{% macro add_months(day, months) %}cast({{ dbt.dateadd('month', months, day) }} as date){% endmacro %}
