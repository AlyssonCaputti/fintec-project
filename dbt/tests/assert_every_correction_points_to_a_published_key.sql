-- Toda correção do log refere uma chave que existe na versão vigente do informe.
select
    fct_data_corrections.correction_key
from {{ ref('fct_data_corrections') }} as fct_data_corrections
left join {{ ref('stg_fund_daily') }} as stg_fund_daily
    on fct_data_corrections.cnpj = stg_fund_daily.cnpj
    and fct_data_corrections.subclass_id = stg_fund_daily.subclass_id
    and fct_data_corrections.reference_date = stg_fund_daily.reference_date
where stg_fund_daily.cnpj is null
