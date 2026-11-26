-- O retorno diário reproduz a razão das cotas publicadas, a menos de 18 casas truncadas.
-- A comparação é em DOUBLE só porque é um teste de ordem de grandeza; o valor testado é decimal.
with fund_days as (

    select
        cnpj,
        subclass_id,
        reference_date,
        quota_value,
        daily_return,
        lag(quota_value) over (
            partition by cnpj, subclass_id order by reference_date
        ) as previous_quota_value
    from {{ ref('fct_fund_daily') }}

)

select
    cnpj,
    subclass_id,
    reference_date
from fund_days
where daily_return is not null
    and abs((1 + cast(daily_return as double)) * previous_quota_value - quota_value)
        > 1e-9 * quota_value
