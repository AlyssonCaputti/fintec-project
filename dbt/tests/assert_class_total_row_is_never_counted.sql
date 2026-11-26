-- BR-MET-08: linha de total de classe (subclasse vazia ao lado de subclasses) não gera retorno.
select
    cnpj,
    subclass_id,
    reference_date
from {{ ref('fct_fund_daily') }}
where is_aggregate_of_subclasses
    and (is_comparable_to_previous_day or daily_return is not null)
