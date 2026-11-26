-- Contrato da Silver imposto por cast explícito: coluna com tipo errado quebra aqui, não nos marts.
with exported_fund_daily as (

    select * from {{ source('silver_export', 'fund_daily') }}

),

typed_fund_daily as (

    select
        fund_type,
        cnpj,
        coalesce(subclass_id, '') as subclass_id,
        cast(reference_date as date) as reference_date,
        cast(date_trunc('month', reference_date) as date) as reference_month_start,
        cast(reference_month as varchar) as partition_month,
        cast(total_value as decimal(17, 2)) as total_value,
        cast(quota_value as decimal(27, 12)) as quota_value,
        cast(net_asset_value as decimal(17, 2)) as net_asset_value,
        cast(inflow as decimal(17, 2)) as inflow,
        cast(outflow as decimal(17, 2)) as outflow,
        cast(shareholders as integer) as shareholders,
        source_layout,
        record_hash,
        valid_from_file as source_file_sha256,
        cast(source_line_number as integer) as source_line_number,
        first_seen_at,
        last_changed_at,
        flag_negative_nav as has_negative_nav,
        flag_missing_in_latest as is_missing_in_latest,
        _run_id as silver_run_id
    from exported_fund_daily

)

select * from typed_fund_daily
