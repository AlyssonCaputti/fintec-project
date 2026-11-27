-- Captação líquida e AUM por gestora e mês (BR-MET-07, BR-MET-08), em centavos (BR-NUM-01).
select
    manager_key,
    reference_month_start,
    sum(fund_series_count) as fund_series_count,
    sum(series_without_period_end_report) as series_without_period_end_report,
    max(period_end_date) as period_end_date,
    {{ round_half_even('sum(net_flow)') }} as net_flow,
    {{ round_half_even('sum(assets_under_management)') }} as assets_under_management
from {{ ref('int_manager_attribution_monthly') }}
group by manager_key, reference_month_start
