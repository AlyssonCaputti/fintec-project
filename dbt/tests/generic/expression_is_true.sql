{# Falha com as linhas que violam a expressão; linha com resultado nulo também viola. #}
{% test expression_is_true(model, expression, column_name=none) %}

select *
from {{ model }}
where not coalesce({{ expression }}, false)

{% endtest %}
