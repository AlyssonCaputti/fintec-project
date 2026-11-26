-- BR-REC-07: o status gravado é o de maior precedência entre as flags da linha.
select
    cnpj,
    subclass_id,
    reference_date,
    reconciliation_status,
    status_from_flags
from {{ ref('int_nav_reconciliation') }}
where reconciliation_status <> status_from_flags
    or (
        reconciliation_status <> 'MATCHED'
        and not list_contains(reconciliation_flags, reconciliation_status)
    )
