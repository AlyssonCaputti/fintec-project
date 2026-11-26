-- Sem dupla contagem classe/subclasse nem fundo dividido a mais entre gestoras (BR-MET-08): o AUM
-- somado das gestoras fecha com o PL das séries no último dia do período, a menos do
-- arredondamento a centavos de cada linha de gestora.
with manager_totals as (

    select
        reference_month_start,
        sum(assets_under_management) as managers_assets,
        count(*) as manager_row_count
    from {{ ref('fct_manager_flows_monthly') }}
    group by reference_month_start

),

series_totals as (

    select
        reference_month_start,
        sum(net_asset_value) as series_assets
    from {{ ref('fct_fund_daily') }}
    where is_period_end_date and not is_aggregate_of_subclasses
    group by reference_month_start

)

select
    manager_totals.reference_month_start,
    manager_totals.managers_assets,
    series_totals.series_assets
from manager_totals
left join series_totals
    on manager_totals.reference_month_start = series_totals.reference_month_start
where abs(manager_totals.managers_assets - coalesce(series_totals.series_assets, 0))
    > 0.005 * manager_totals.manager_row_count
