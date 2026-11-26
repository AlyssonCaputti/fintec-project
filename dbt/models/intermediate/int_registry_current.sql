-- Versão vigente do cadastro por série, com a quantidade de gestoras vigentes.
with current_registry as (

    select
        cnpj,
        subclass_id,
        fund_type,
        fund_name,
        registry_status,
        anbima_classification,
        valid_from
    from {{ ref('stg_fund_registry') }}
    where is_current

),

current_manager_counts as (

    select
        cnpj,
        subclass_id,
        count(*) as current_manager_count
    from {{ ref('stg_fund_manager') }}
    where is_current
    group by cnpj, subclass_id

)

select
    current_registry.cnpj,
    current_registry.subclass_id,
    current_registry.fund_type,
    current_registry.fund_name,
    current_registry.registry_status,
    current_registry.anbima_classification,
    current_registry.valid_from,
    coalesce(current_manager_counts.current_manager_count, 0) as current_manager_count
from current_registry
left join current_manager_counts
    on current_registry.cnpj = current_manager_counts.cnpj
    and current_registry.subclass_id = current_manager_counts.subclass_id
