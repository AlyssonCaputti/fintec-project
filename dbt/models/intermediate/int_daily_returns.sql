-- Retorno diário pela cota, só entre dias úteis consecutivos sem lacuna (BR-MET-01).
-- A razão de cotas é calculada em inteiro escalado por 10^18 (ver macros/decimal_math.sql).
with enriched_fund_daily as (

    select * from {{ ref('int_fund_daily_enriched') }}

),

cdi_by_day as (

    select
        rate_date,
        daily_factor
    from {{ ref('stg_cdi_daily') }}

),

fund_days_with_previous as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        quota_value,
        is_business_day,
        business_day_number,
        is_aggregate_of_subclasses,
        lag(reference_date) over series_by_date as previous_reference_date,
        lag(quota_value) over series_by_date as previous_quota_value,
        lag(is_business_day) over series_by_date as previous_is_business_day,
        lag(business_day_number) over series_by_date as previous_business_day_number
    from enriched_fund_daily
    window series_by_date as (partition by cnpj, subclass_id order by reference_date)

),

fund_days_with_gap as (

    select
        *,
        case
            when is_business_day and previous_is_business_day
                then business_day_number - previous_business_day_number - 1
        end as missing_business_days
    from fund_days_with_previous

),

fund_days_with_comparability as (

    select
        *,
        coalesce(
            missing_business_days = 0
            and not is_aggregate_of_subclasses
            and quota_value > 0
            and previous_quota_value > 0,
            false
        ) as is_comparable_to_previous_day
    from fund_days_with_gap

),

fund_days_with_ratio as (

    select
        *,
        case
            when is_comparable_to_previous_day
                then {{ scaled_ratio('quota_value', 12, 'previous_quota_value', 12) }}
        end as quota_ratio_scaled
    from fund_days_with_comparability

)

select
    fund_days_with_ratio.cnpj,
    fund_days_with_ratio.subclass_id,
    fund_days_with_ratio.reference_date,
    fund_days_with_ratio.reference_month_start,
    fund_days_with_ratio.previous_reference_date,
    fund_days_with_ratio.missing_business_days,
    fund_days_with_ratio.is_comparable_to_previous_day,
    fund_days_with_ratio.quota_ratio_scaled,
    case
        when fund_days_with_ratio.is_comparable_to_previous_day
            then {{ from_scaled_integer('fund_days_with_ratio.quota_ratio_scaled - ' ~ 10 ** 18) }}
    end as daily_return,
    cdi_by_day.daily_factor as cdi_daily_factor,
    -- O fator do CDI tem 16 casas; ×100 o põe na mesma escala 10^18 do fator do fundo.
    case
        when cdi_by_day.daily_factor is not null
            then {{ scaled_integer('cdi_by_day.daily_factor', 16) }} * 100
    end as cdi_factor_scaled
from fund_days_with_ratio
left join cdi_by_day
    on fund_days_with_ratio.reference_date = cdi_by_day.rate_date
