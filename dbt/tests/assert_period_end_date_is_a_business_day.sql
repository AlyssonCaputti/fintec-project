-- O fim do período (BR-MET-08) é sempre um dia útil do calendário.
select
    fct_manager_flows_monthly.manager_key,
    fct_manager_flows_monthly.reference_month_start,
    fct_manager_flows_monthly.period_end_date
from {{ ref('fct_manager_flows_monthly') }} as fct_manager_flows_monthly
inner join {{ ref('dim_date') }} as calendar_day
    on fct_manager_flows_monthly.period_end_date = calendar_day.calendar_date
where not calendar_day.is_business_day
