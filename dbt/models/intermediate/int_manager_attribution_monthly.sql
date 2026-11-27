-- Atribui PL e fluxo de cada série-dia às gestoras vigentes na data (BR-SCD-05). Com mais de uma
-- gestora, divide em partes iguais (peso 1/n), para a soma entre gestoras fechar com o total do
-- mercado. Série sem gestora vai para NOT_INFORMED com peso 1. Total de classe fica de fora
-- (BR-MET-08). Valores em DECIMAL(38,20): arredondar a centavos é papel dos marts (BR-NUM-01).
with counted_fund_days as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        fund_type,
        net_asset_value,
        net_flow,
        manager_count,
        is_period_end_date,
        -- Série ativa no mês sem informe no fim do período: fora do AUM, contada à parte.
        bool_or(is_period_end_date) over (
            partition by cnpj, subclass_id, reference_month_start
        ) as has_period_end_report
    from {{ ref('int_fund_daily_enriched') }}
    where not is_aggregate_of_subclasses

),

registered_attributions as (

    select
        managers.manager_key,
        counted_fund_days.cnpj,
        counted_fund_days.subclass_id,
        counted_fund_days.reference_date,
        counted_fund_days.reference_month_start,
        counted_fund_days.fund_type,
        counted_fund_days.net_asset_value,
        counted_fund_days.net_flow,
        counted_fund_days.is_period_end_date,
        counted_fund_days.has_period_end_report,
        {{ divide_decimal('1', 0, 'counted_fund_days.manager_count', 0) }} as attribution_weight
    from counted_fund_days
    inner join {{ ref('stg_fund_manager') }} as managers
        on counted_fund_days.cnpj = managers.cnpj
        and counted_fund_days.subclass_id = managers.subclass_id
        and counted_fund_days.reference_date between managers.valid_from and managers.valid_to

),

unassigned_attributions as (

    select
        'NOT_INFORMED' as manager_key,
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        fund_type,
        net_asset_value,
        net_flow,
        is_period_end_date,
        has_period_end_report,
        cast(1 as decimal(38, 18)) as attribution_weight
    from counted_fund_days
    where manager_count = 0

),

attributions as (

    select * from registered_attributions
    union all
    select * from unassigned_attributions

)

select
    attributions.manager_key,
    attributions.fund_type,
    attributions.reference_month_start,
    count(distinct attributions.cnpj || '|' || attributions.subclass_id) as fund_series_count,
    count(distinct attributions.cnpj || '|' || attributions.subclass_id)
        filter (where not attributions.has_period_end_report) as series_without_period_end_report,
    max(period_end_dates.period_end_date) as period_end_date,
    cast(
        sum(attributions.net_flow * attributions.attribution_weight) as decimal(38, 20)
    ) as net_flow,
    cast(
        coalesce(
            sum(attributions.net_asset_value * attributions.attribution_weight)
                filter (where attributions.is_period_end_date),
            0
        ) as decimal(38, 20)
    ) as assets_under_management
from attributions
left join {{ ref('int_period_end_dates') }} as period_end_dates
    on attributions.reference_month_start = period_end_dates.reference_month_start
group by attributions.manager_key, attributions.fund_type, attributions.reference_month_start
