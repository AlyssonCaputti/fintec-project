with exported_registry as (

    select * from {{ source('silver_export', 'fund_registry_scd2') }}

),

typed_registry as (

    select
        cnpj,
        coalesce(subclass_id, '') as subclass_id,
        entity_level,
        fund_type,
        fund_name,
        registry_status,
        anbima_classification,
        administrator_name,
        cast(valid_from as date) as valid_from,
        cast(valid_to as date) as valid_to,
        is_current,
        attr_hash
    from exported_registry

)

select * from typed_registry
