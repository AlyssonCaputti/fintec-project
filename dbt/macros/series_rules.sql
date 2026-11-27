{#
    A linha de total da classe (subclass_id vazio) que convive, no mesmo dia, com linhas de
    subclasse da mesma classe repete as subclasses e fica fora de AUM, fluxo e retorno (BR-MET-08).
    Usar dentro de um select sobre colunas cnpj, subclass_id e reference_date.
#}
{% macro is_aggregate_of_subclasses_expression() -%}
    subclass_id = '' and bool_or(subclass_id <> '') over (partition by cnpj, reference_date)
{%- endmacro %}
