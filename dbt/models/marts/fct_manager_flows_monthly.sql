-- Captação líquida e AUM por gestora e mês (BR-MET-07, BR-MET-08), em centavos (BR-NUM-01).
select
    manager_key,
    reference_month_start,
    sum(fund_series_count) as fund_series_count,
    max(period_end_date) as period_end_date,
    cast(round(sum(net_flow), 2) as decimal(38, 2)) as net_flow,
    cast(round(sum(assets_under_management), 2) as decimal(38, 2)) as assets_under_management
from {{ ref('int_manager_attribution_monthly') }}
group by manager_key, reference_month_start
