-- Calendário de dias úteis ANBIMA vindo da seed gerada de configs/calendars (BR-REC-03).
with calendar_days as (

    select
        calendar_date,
        is_weekend,
        is_holiday
    from {{ ref('business_calendar') }}

),

flagged_days as (

    select
        calendar_date,
        is_weekend,
        is_holiday,
        not is_weekend and not is_holiday as is_business_day
    from calendar_days

),

numbered_days as (

    select
        calendar_date,
        is_weekend,
        is_holiday,
        is_business_day,
        cast(date_trunc('month', calendar_date) as date) as month_start,
        sum(case when is_business_day then 1 else 0 end)
            over (order by calendar_date) as business_day_number
    from flagged_days

),

days_with_month_end as (

    select
        *,
        max(calendar_date) filter (where is_business_day)
            over (partition by month_start) as last_business_day_of_month
    from numbered_days

)

select
    calendar_date,
    extract(year from calendar_date) as calendar_year,
    extract(quarter from calendar_date) as calendar_quarter,
    extract(month from calendar_date) as calendar_month,
    month_start,
    isodow(calendar_date) as iso_weekday,
    is_weekend,
    is_holiday,
    is_business_day,
    business_day_number,
    last_business_day_of_month,
    coalesce(calendar_date = last_business_day_of_month, false) as is_last_business_day_of_month,
    -- Come-cotas: último dia útil de maio e de novembro (BR-REC-02).
    coalesce(
        calendar_date = last_business_day_of_month and extract(month from calendar_date) in (5, 11),
        false
    ) as is_come_cotas_date
from days_with_month_end
