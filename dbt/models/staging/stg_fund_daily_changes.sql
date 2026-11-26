with exported_changes as (

    select * from {{ source('silver_export', 'fund_daily_changes') }}

),

typed_changes as (

    select
        cnpj,
        coalesce(subclass_id, '') as subclass_id,
        cast(reference_date as date) as reference_date,
        field_name,
        previous_value,
        new_value,
        previous_file_sha256,
        new_file_sha256,
        changed_at
    from exported_changes

)

select * from typed_changes
