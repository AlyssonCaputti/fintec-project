with enriched_fund_daily as (

    select * from {{ ref('int_fund_daily_enriched') }}

),

daily_returns as (

    select * from {{ ref('int_daily_returns') }}

),

reconciliation as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reconciliation_status
    from {{ ref('stg_nav_reconciliation') }}

)

select
    enriched_fund_daily.cnpj,
    enriched_fund_daily.subclass_id,
    enriched_fund_daily.reference_date,
    enriched_fund_daily.reference_month_start,
    enriched_fund_daily.fund_type,
    enriched_fund_daily.total_value,
    enriched_fund_daily.quota_value,
    enriched_fund_daily.net_asset_value,
    enriched_fund_daily.inflow,
    enriched_fund_daily.outflow,
    enriched_fund_daily.net_flow,
    enriched_fund_daily.shareholders,
    daily_returns.previous_reference_date,
    daily_returns.missing_business_days,
    daily_returns.is_comparable_to_previous_day,
    daily_returns.daily_return,
    daily_returns.cdi_daily_factor,
    reconciliation.reconciliation_status,
    enriched_fund_daily.registry_valid_from,
    enriched_fund_daily.manager_count,
    enriched_fund_daily.is_aggregate_of_subclasses,
    enriched_fund_daily.is_period_end_date,
    enriched_fund_daily.has_negative_nav,
    enriched_fund_daily.is_missing_in_latest,
    enriched_fund_daily.source_file_sha256,
    enriched_fund_daily.source_line_number
from enriched_fund_daily
left join daily_returns
    on enriched_fund_daily.cnpj = daily_returns.cnpj
    and enriched_fund_daily.subclass_id = daily_returns.subclass_id
    and enriched_fund_daily.reference_date = daily_returns.reference_date
left join reconciliation
    on enriched_fund_daily.cnpj = reconciliation.cnpj
    and enriched_fund_daily.subclass_id = reconciliation.subclass_id
    and enriched_fund_daily.reference_date = reconciliation.reference_date
