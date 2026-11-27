-- Informe diário com calendário, cadastro vigente na data (BR-SCD-05) e marcas de contagem.
with fund_daily as (

    select * from {{ ref('stg_fund_daily') }}

),

business_calendar as (

    select
        calendar_date,
        is_business_day,
        business_day_number
    from {{ ref('dim_date') }}

),

period_end_dates as (

    select
        reference_month_start,
        period_end_date
    from {{ ref('int_period_end_dates') }}

),

registry_versions as (

    select
        cnpj,
        subclass_id,
        fund_type,
        valid_from,
        valid_to
    from {{ ref('stg_fund_registry') }}

),

managers_per_fund_day as (

    select
        fund_daily.cnpj,
        fund_daily.subclass_id,
        fund_daily.reference_date,
        count(*) as manager_count
    from fund_daily
    inner join {{ ref('stg_fund_manager') }} as managers
        on fund_daily.cnpj = managers.cnpj
        and fund_daily.subclass_id = managers.subclass_id
        and fund_daily.reference_date between managers.valid_from and managers.valid_to
    group by fund_daily.cnpj, fund_daily.subclass_id, fund_daily.reference_date

),

fund_daily_with_context as (

    select
        fund_daily.*,
        business_calendar.is_business_day,
        business_calendar.business_day_number,
        period_end_dates.period_end_date,
        registry_versions.valid_from as registry_valid_from,
        coalesce(fund_daily.fund_type, registry_versions.fund_type, 'NOT_CLASSIFIED') as resolved_fund_type,
        coalesce(managers_per_fund_day.manager_count, 0) as manager_count
    from fund_daily
    left join business_calendar
        on fund_daily.reference_date = business_calendar.calendar_date
    left join period_end_dates
        on fund_daily.reference_month_start = period_end_dates.reference_month_start
    left join registry_versions
        on fund_daily.cnpj = registry_versions.cnpj
        and fund_daily.subclass_id = registry_versions.subclass_id
        and fund_daily.reference_date between registry_versions.valid_from and registry_versions.valid_to
    left join managers_per_fund_day
        on fund_daily.cnpj = managers_per_fund_day.cnpj
        and fund_daily.subclass_id = managers_per_fund_day.subclass_id
        and fund_daily.reference_date = managers_per_fund_day.reference_date

),

flagged_fund_daily as (

    select
        *,
        -- A linha de total da classe repete as subclasses: fora de AUM e fluxo (BR-MET-08).
        {{ is_aggregate_of_subclasses_expression() }} as is_aggregate_of_subclasses,
        -- Fim do período definido em int_period_end_dates (BR-MET-08).
        coalesce(reference_date = period_end_date, false) as is_period_end_date
    from fund_daily_with_context

)

select
    cnpj,
    subclass_id,
    reference_date,
    reference_month_start,
    partition_month,
    resolved_fund_type as fund_type,
    total_value,
    quota_value,
    net_asset_value,
    inflow,
    outflow,
    cast(inflow - outflow as decimal(38, 2)) as net_flow,
    shareholders,
    has_negative_nav,
    is_missing_in_latest,
    is_business_day,
    business_day_number,
    registry_valid_from,
    manager_count,
    is_aggregate_of_subclasses,
    is_period_end_date,
    source_file_sha256,
    source_line_number,
    first_seen_at,
    last_changed_at
from flagged_fund_daily
