with exported_reconciliation as (

    select * from {{ source('silver_export', 'nav_reconciliation') }}

),

typed_reconciliation as (

    select
        cnpj,
        coalesce(subclass_id, '') as subclass_id,
        cast(reference_date as date) as reference_date,
        cast(previous_reference_date as date) as previous_reference_date,
        reconciliation_status,
        reconciliation_flags,
        explained_reason,
        cast(missing_business_days as integer) as missing_business_days,
        cast(net_asset_value as decimal(17, 2)) as net_asset_value,
        cast(previous_net_asset_value as decimal(17, 2)) as previous_net_asset_value,
        cast(quota_value as decimal(27, 12)) as quota_value,
        cast(previous_quota_value as decimal(27, 12)) as previous_quota_value,
        cast(inflow as decimal(17, 2)) as inflow,
        cast(outflow as decimal(17, 2)) as outflow,
        cast(implied_flow as decimal(38, 18)) as implied_flow,
        cast(reported_flow as decimal(38, 2)) as reported_flow,
        cast(divergence as decimal(38, 18)) as divergence,
        cast(relative_divergence as decimal(38, 18)) as relative_divergence,
        source_file_sha256,
        previous_source_file_sha256
    from exported_reconciliation

)

select * from typed_reconciliation
