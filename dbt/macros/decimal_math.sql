{#
    O DuckDB devolve DOUBLE em DECIMAL / DECIMAL. Para manter cota, retorno e participação em
    decimal (BR-NUM-01, BR-NUM-03), divido e multiplico inteiros escalados (HUGEINT) e volto
    para DECIMAL(38, 18). A divisão trunca em 18 casas, em direção a zero; o arredondamento só
    existe na apresentação. Estouro de faixa levanta erro, nunca devolve valor errado.
#}

{% macro scaled_integer(expression, scale) -%}
    cast({{ expression }} * {{ 10 ** scale }} as hugeint)
{%- endmacro %}

{% macro from_scaled_integer(expression, scale=18) -%}
    {#- decimal(38, 0) * 10^-scale desloca a vírgula sem passar por DOUBLE -#}
    cast({{ expression }} as decimal(38, 0))
        * cast('0.{{ '0' * (scale - 1) }}1' as decimal({{ scale + 1 }}, {{ scale }}))
{%- endmacro %}

{# Razão numerator / denominator como inteiro escalado por 10^18. Denominador zero dá nulo. #}
{% macro scaled_ratio(numerator, numerator_scale, denominator, denominator_scale) -%}
    (
        {{ scaled_integer(numerator, numerator_scale) }}
        * {{ 10 ** (18 + denominator_scale - numerator_scale) }}
    ) // {{ scaled_integer(denominator, denominator_scale) }}
{%- endmacro %}

{% macro divide_decimal(numerator, numerator_scale, denominator, denominator_scale) -%}
    {{ from_scaled_integer(scaled_ratio(numerator, numerator_scale, denominator, denominator_scale)) }}
{%- endmacro %}

{# Produto de uma lista de fatores escalados por 10^18, truncando em 18 casas a cada passo. #}
{% macro compound_scaled_factors(factors) -%}
    list_reduce({{ factors }}, (accumulated, factor) -> (accumulated * factor) // {{ 10 ** 18 }})
{%- endmacro %}

{# Ordem de precedência do status de reconciliação (BR-REC-07), do mais grave ao menos grave. #}
{% macro reconciliation_status_precedence() -%}
    ['GAP', 'ORPHAN_REGISTRY', 'STATUS_MISMATCH', 'DIVERGENT', 'EXPLAINED', 'WITHIN_TOLERANCE', 'MATCHED']
{%- endmacro %}
