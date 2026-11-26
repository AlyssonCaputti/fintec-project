-- BR-REC-08: a divergência gravada é o fluxo implícito menos o informado; GAP não compara.
select
    cnpj,
    subclass_id,
    reference_date,
    implied_flow,
    reported_flow,
    divergence
from {{ ref('fct_nav_reconciliation') }}
where (missing_business_days = 0 and divergence <> implied_flow - reported_flow)
    or (missing_business_days > 0 and divergence is not null)
    or reported_flow <> inflow - outflow
