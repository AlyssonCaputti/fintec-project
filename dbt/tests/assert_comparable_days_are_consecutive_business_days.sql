-- BR-MET-01: retorno só entre dias úteis consecutivos do calendário, sem GAP.
select
    fct_fund_daily.cnpj,
    fct_fund_daily.subclass_id,
    fct_fund_daily.reference_date
from {{ ref('fct_fund_daily') }} as fct_fund_daily
inner join {{ ref('dim_date') }} as current_day
    on fct_fund_daily.reference_date = current_day.calendar_date
inner join {{ ref('dim_date') }} as previous_day
    on fct_fund_daily.previous_reference_date = previous_day.calendar_date
where fct_fund_daily.is_comparable_to_previous_day
    and not (
        current_day.is_business_day
        and previous_day.is_business_day
        and current_day.business_day_number - previous_day.business_day_number = 1
    )
