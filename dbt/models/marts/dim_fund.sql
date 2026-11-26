-- Uma linha por versão do cadastro da série (SCD2). Gestora fica na ponte bridge_fund_manager.
select
    md5(cnpj || '|' || subclass_id || '|' || cast(valid_from as varchar)) as fund_version_key,
    cnpj,
    subclass_id,
    entity_level,
    fund_type,
    fund_name,
    registry_status,
    anbima_classification,
    administrator_name,
    valid_from,
    valid_to,
    is_current,
    attr_hash
from {{ ref('stg_fund_registry') }}
