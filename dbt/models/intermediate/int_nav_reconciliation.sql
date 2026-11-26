-- Reconciliação da Silver com o tipo de fundo e o mês, e o status recalculado pela precedência.
with reconciliation as (

    select * from {{ ref('stg_nav_reconciliation') }}

),

fund_context as (

    select
        cnpj,
        subclass_id,
        reference_date,
        reference_month_start,
        fund_type
    from {{ ref('int_fund_daily_enriched') }}

),

reconciliation_with_context as (

    select
        reconciliation.*,
        fund_context.reference_month_start,
        fund_context.fund_type
    from reconciliation
    left join fund_context
        on reconciliation.cnpj = fund_context.cnpj
        and reconciliation.subclass_id = fund_context.subclass_id
        and reconciliation.reference_date = fund_context.reference_date

)

select
    *,
    -- Primeiro status da lista de precedência que aparece nas flags (BR-REC-07).
    coalesce(
        list_filter(
            {{ reconciliation_status_precedence() }},
            candidate_status -> list_contains(reconciliation_flags, candidate_status)
        )[1],
        'MATCHED'
    ) as status_from_flags,
    reconciliation_status = 'DIVERGENT' as is_divergent
from reconciliation_with_context
