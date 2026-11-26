{# Um schema só (main): o DuckDB local não precisa de um schema por camada. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ target.schema }}
{%- endmacro %}
