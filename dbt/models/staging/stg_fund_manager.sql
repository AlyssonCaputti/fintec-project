with exported_managers as (

    select * from {{ source('silver_export', 'fund_manager_scd2') }}

),

typed_managers as (

    select
        cnpj,
        coalesce(subclass_id, '') as subclass_id,
        manager_key,
        manager_name,
        manager_person_type,
        cast(valid_from as date) as valid_from,
        cast(valid_to as date) as valid_to,
        is_current
    from exported_managers

)

select * from typed_managers
