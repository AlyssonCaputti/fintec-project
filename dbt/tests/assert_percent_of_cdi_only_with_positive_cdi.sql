-- BR-MET-04: percentual do CDI só existe quando o CDI acumulado é positivo.
select
    cnpj,
    subclass_id,
    reference_month_start,
    cdi_accumulated_return,
    percent_of_cdi
from {{ ref('fct_fund_monthly_performance') }}
where (percent_of_cdi is not null and not coalesce(cdi_accumulated_return > 0, false))
    or (percent_of_cdi is null and cdi_accumulated_return > 0 and period_return is not null)
