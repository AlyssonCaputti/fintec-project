-- Desempenho mensal por série. Período = mês de calendário; o retorno do primeiro dia útil do mês
-- usa a cota do último dia útil anterior (o dia pertence ao mês em que o retorno é realizado).
with monthly_activity as (

    select
        cnpj,
        subclass_id,
        reference_month_start,
        arg_max(fund_type, reference_date) as fund_type,
        count(*) as observation_count,
        min(reference_date) as first_reference_date,
        max(reference_date) as last_reference_date,
        cast(sum(net_flow) as decimal(38, 2)) as net_flow,
        max(net_asset_value) filter (where is_period_end_date) as period_end_net_asset_value,
        arg_min(shareholders, reference_date) as first_shareholders,
        max(shareholders) filter (where is_period_end_date) as period_end_shareholders
    from {{ ref('int_fund_daily_enriched') }}
    group by cnpj, subclass_id, reference_month_start

),

reconciliation_per_month as (

    select
        cnpj,
        subclass_id,
        reference_month_start,
        count(*) as reconciled_day_count,
        count(*) filter (where is_divergent) as divergent_day_count
    from {{ ref('int_nav_reconciliation') }}
    group by cnpj, subclass_id, reference_month_start

),

return_statistics as (

    select * from {{ ref('int_monthly_return_statistics') }}

),

monthly_returns as (

    select
        monthly_activity.cnpj,
        monthly_activity.subclass_id,
        monthly_activity.reference_month_start,
        monthly_activity.fund_type,
        monthly_activity.observation_count,
        monthly_activity.first_reference_date,
        monthly_activity.last_reference_date,
        monthly_activity.net_flow,
        monthly_activity.period_end_net_asset_value,
        monthly_activity.first_shareholders,
        monthly_activity.period_end_shareholders,
        reconciliation_per_month.reconciled_day_count,
        reconciliation_per_month.divergent_day_count,
        return_statistics.return_observation_count,
        return_statistics.missing_business_day_total,
        return_statistics.return_days_without_cdi,
        return_statistics.daily_return_standard_deviation,
        case
            when return_statistics.fund_growth_factor_scaled is not null
                then {{ from_scaled_integer('return_statistics.fund_growth_factor_scaled - ' ~ 10 ** 18) }}
        end as period_return,
        case
            when return_statistics.return_days_without_cdi = 0
                and return_statistics.cdi_growth_factor_scaled is not null
                then {{ from_scaled_integer('return_statistics.cdi_growth_factor_scaled - ' ~ 10 ** 18) }}
        end as cdi_accumulated_return,
        case
            when return_statistics.lowest_ratio_to_peak_scaled is not null
                then {{ from_scaled_integer('return_statistics.lowest_ratio_to_peak_scaled - ' ~ 10 ** 18) }}
        end as max_drawdown
    from monthly_activity
    left join reconciliation_per_month
        on monthly_activity.cnpj = reconciliation_per_month.cnpj
        and monthly_activity.subclass_id = reconciliation_per_month.subclass_id
        and monthly_activity.reference_month_start = reconciliation_per_month.reference_month_start
    left join return_statistics
        on monthly_activity.cnpj = return_statistics.cnpj
        and monthly_activity.subclass_id = return_statistics.subclass_id
        and monthly_activity.reference_month_start = return_statistics.reference_month_start

)

select
    cnpj,
    subclass_id,
    reference_month_start,
    fund_type,
    observation_count,
    first_reference_date,
    last_reference_date,
    coalesce(return_observation_count, 0) as return_observation_count,
    coalesce(missing_business_day_total, 0) as missing_business_day_total,
    period_return,
    cdi_accumulated_return,
    -- BR-MET-04: sem percentual quando o CDI acumulado não é positivo.
    case
        when cdi_accumulated_return > 0
            then {{ divide_decimal('period_return', 18, 'cdi_accumulated_return', 18) }}
    end as percent_of_cdi,
    -- BR-MET-05: DOUBLE só aqui (BR-NUM-04), com o mínimo de observações da variável do projeto.
    case
        when return_observation_count >= {{ var('minimum_volatility_observations') }}
            then daily_return_standard_deviation * sqrt({{ var('business_days_per_year') }})
    end as annualized_volatility,
    max_drawdown,
    net_flow,
    period_end_net_asset_value,
    first_shareholders,
    period_end_shareholders,
    period_end_shareholders - first_shareholders as shareholders_change,
    coalesce(reconciled_day_count, 0) as reconciled_day_count,
    coalesce(divergent_day_count, 0) as divergent_day_count
from monthly_returns
