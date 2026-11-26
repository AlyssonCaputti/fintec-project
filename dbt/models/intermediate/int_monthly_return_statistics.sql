-- Agregados do mês por série: retorno composto, CDI composto, volatilidade e drawdown.
-- Estatística (desvio padrão, raiz) usa DOUBLE, permitido só na Gold pela BR-NUM-04; nenhum
-- valor monetário ou de cota passa por DOUBLE.
with daily_returns as (

    select * from {{ ref('int_daily_returns') }}

),

fund_daily_quotas as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        quota_value
    from {{ ref('int_fund_daily_enriched') }}
    where not is_aggregate_of_subclasses

),

running_peaks as (

    select
        *,
        max(quota_value) over (
            partition by cnpj, subclass_id, reference_month_start
            order by reference_date
            rows between unbounded preceding and current row
        ) as peak_quota_value
    from fund_daily_quotas

),

drawdowns_per_month as (

    select
        cnpj,
        subclass_id,
        reference_month_start,
        min({{ scaled_ratio('quota_value', 12, 'peak_quota_value', 12) }}) as lowest_ratio_to_peak_scaled
    from running_peaks
    group by cnpj, subclass_id, reference_month_start

),

compounded_returns_per_month as (

    select
        cnpj,
        subclass_id,
        reference_month_start,
        count(*) filter (where is_comparable_to_previous_day) as return_observation_count,
        count(*) filter (
            where is_comparable_to_previous_day and cdi_factor_scaled is null
        ) as return_days_without_cdi,
        sum(missing_business_days) as missing_business_day_total,
        {{ compound_scaled_factors(
            'list(quota_ratio_scaled order by reference_date) filter (where quota_ratio_scaled is not null)'
        ) }} as fund_growth_factor_scaled,
        {{ compound_scaled_factors(
            'list(cdi_factor_scaled order by reference_date) '
            ~ 'filter (where is_comparable_to_previous_day and cdi_factor_scaled is not null)'
        ) }} as cdi_growth_factor_scaled,
        stddev_samp(cast(daily_return as double)) filter (
            where is_comparable_to_previous_day
        ) as daily_return_standard_deviation
    from daily_returns
    group by cnpj, subclass_id, reference_month_start

)

select
    compounded_returns_per_month.cnpj,
    compounded_returns_per_month.subclass_id,
    compounded_returns_per_month.reference_month_start,
    compounded_returns_per_month.return_observation_count,
    compounded_returns_per_month.return_days_without_cdi,
    coalesce(compounded_returns_per_month.missing_business_day_total, 0) as missing_business_day_total,
    compounded_returns_per_month.fund_growth_factor_scaled,
    compounded_returns_per_month.cdi_growth_factor_scaled,
    compounded_returns_per_month.daily_return_standard_deviation,
    drawdowns_per_month.lowest_ratio_to_peak_scaled
from compounded_returns_per_month
left join drawdowns_per_month
    on compounded_returns_per_month.cnpj = drawdowns_per_month.cnpj
    and compounded_returns_per_month.subclass_id = drawdowns_per_month.subclass_id
    and compounded_returns_per_month.reference_month_start = drawdowns_per_month.reference_month_start
