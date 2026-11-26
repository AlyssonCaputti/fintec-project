-- BR-MET-07: a captação líquida das gestoras fecha com a das séries, sem o total de classe.
with manager_totals as (

    select
        reference_month_start,
        sum(net_flow) as managers_net_flow,
        count(*) as manager_row_count
    from {{ ref('fct_manager_flows_monthly') }}
    group by reference_month_start

),

series_totals as (

    select
        reference_month_start,
        sum(net_flow) as series_net_flow
    from {{ ref('fct_fund_daily') }}
    where not is_aggregate_of_subclasses
    group by reference_month_start

)

select
    manager_totals.reference_month_start,
    manager_totals.managers_net_flow,
    series_totals.series_net_flow
from manager_totals
left join series_totals
    on manager_totals.reference_month_start = series_totals.reference_month_start
where abs(manager_totals.managers_net_flow - coalesce(series_totals.series_net_flow, 0))
    > 0.005 * manager_totals.manager_row_count
