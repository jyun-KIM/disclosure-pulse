{# 여러 칼럼 조합이 유일한지 검사 (외부 패키지 없이). 중복된 조합을 반환하면 실패. #}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
