{#
    Unicidade no grão do modelo: falha com uma linha por combinação repetida (BR-KEY-03).
    Colunas nulas contam como valor, para um grão com nulo não passar despercebido.
#}
{% test unique_combination(model, combination_of_columns) %}

select
    {{ combination_of_columns | join(', ') }},
    count(*) as row_count
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1

{% endtest %}
