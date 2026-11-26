-- O AUM de uma gestora num mês nunca é negativo.
select
    manager_key,
    reference_month_start,
    assets_under_management
from {{ ref('fct_manager_flows_monthly') }}
where assets_under_management < 0
