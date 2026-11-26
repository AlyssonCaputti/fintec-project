-- Relação 1:N entre série e gestora, com validade. É o que evita dupla contagem de PL e fluxo
-- quando um fundo tem mais de uma gestora ao mesmo tempo.
select
    md5(cnpj || '|' || subclass_id || '|' || manager_key || '|' || cast(valid_from as varchar)) as fund_manager_key,
    cnpj,
    subclass_id,
    manager_key,
    valid_from,
    valid_to,
    is_current
from {{ ref('stg_fund_manager') }}
