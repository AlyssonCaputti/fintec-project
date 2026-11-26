-- Taxa de correção retroativa da fonte por competência (BR-MET-10): chaves com mudança sobre
-- chaves publicadas.
with published_keys_per_month as (

    select
        reference_month_start,
        count(*) as published_key_count
    from {{ ref('stg_fund_daily') }}
    group by reference_month_start

),

corrected_keys_per_month as (

    select
        reference_month_start,
        count(distinct cnpj || '|' || subclass_id || '|' || cast(reference_date as varchar))
            as corrected_key_count
    from {{ ref('fct_data_corrections') }}
    group by reference_month_start

)

select
    published_keys_per_month.reference_month_start,
    published_keys_per_month.published_key_count,
    coalesce(corrected_keys_per_month.corrected_key_count, 0) as corrected_key_count,
    {{ divide_decimal(
        'coalesce(corrected_keys_per_month.corrected_key_count, 0)', 0,
        'published_keys_per_month.published_key_count', 0
    ) }} as correction_rate
from published_keys_per_month
left join corrected_keys_per_month
    on published_keys_per_month.reference_month_start = corrected_keys_per_month.reference_month_start
