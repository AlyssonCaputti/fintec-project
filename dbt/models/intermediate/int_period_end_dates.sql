-- Fim do período de cada mês (BR-MET-08). Mês fechado: último dia útil do calendário. Mês em
-- andamento (o mais recente com informe): último dia útil em que ao menos a fração configurada das
-- séries ativas do mês informou, para um dia com poucos informes não virar o fim do mês.
with fund_days as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        {{ is_aggregate_of_subclasses_expression() }} as is_aggregate_of_subclasses
    from {{ ref('stg_fund_daily') }}

),

counted_series_days as (

    select
        cnpj || '|' || subclass_id as series_key,
        reference_date,
        reference_month_start
    from fund_days
    where not is_aggregate_of_subclasses

),

active_series_per_month as (

    select
        reference_month_start,
        count(distinct series_key) as active_series_count
    from counted_series_days
    group by reference_month_start

),

reporting_series_per_day as (

    select
        reference_month_start,
        reference_date,
        count(distinct series_key) as reporting_series_count
    from counted_series_days
    group by reference_month_start, reference_date

),

calendar_months as (

    select distinct
        month_start,
        last_business_day_of_month
    from {{ ref('dim_date') }}

),

latest_data_month as (

    select max(reference_month_start) as latest_month_start
    from active_series_per_month

),

latest_qualifying_day_per_month as (

    select
        reporting_series_per_day.reference_month_start,
        max(reporting_series_per_day.reference_date) as latest_qualifying_day
    from reporting_series_per_day
    inner join active_series_per_month
        on reporting_series_per_day.reference_month_start
            = active_series_per_month.reference_month_start
    inner join {{ ref('dim_date') }} as calendar_day
        on reporting_series_per_day.reference_date = calendar_day.calendar_date
    where calendar_day.is_business_day
        and reporting_series_per_day.reporting_series_count
            >= {{ var('minimum_period_end_reporting_share') }}
                * active_series_per_month.active_series_count
    group by reporting_series_per_day.reference_month_start

),

months_with_period_end as (

    select
        active_series_per_month.reference_month_start,
        active_series_per_month.active_series_count,
        active_series_per_month.reference_month_start < latest_data_month.latest_month_start
            as is_closed_month,
        case
            when active_series_per_month.reference_month_start < latest_data_month.latest_month_start
                then calendar_months.last_business_day_of_month
            else latest_qualifying_day_per_month.latest_qualifying_day
        end as period_end_date
    from active_series_per_month
    cross join latest_data_month
    left join calendar_months
        on active_series_per_month.reference_month_start = calendar_months.month_start
    left join latest_qualifying_day_per_month
        on active_series_per_month.reference_month_start
            = latest_qualifying_day_per_month.reference_month_start

),

reporting_at_period_end as (

    select
        months_with_period_end.reference_month_start,
        coalesce(reporting_series_per_day.reporting_series_count, 0) as series_reporting_at_period_end
    from months_with_period_end
    left join reporting_series_per_day
        on months_with_period_end.reference_month_start = reporting_series_per_day.reference_month_start
        and months_with_period_end.period_end_date = reporting_series_per_day.reference_date

)

select
    months_with_period_end.reference_month_start,
    months_with_period_end.is_closed_month,
    months_with_period_end.period_end_date,
    months_with_period_end.active_series_count,
    reporting_at_period_end.series_reporting_at_period_end,
    months_with_period_end.active_series_count
        - reporting_at_period_end.series_reporting_at_period_end as series_without_period_end_report
from months_with_period_end
inner join reporting_at_period_end
    on months_with_period_end.reference_month_start = reporting_at_period_end.reference_month_start
