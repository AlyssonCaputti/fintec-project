-- Uma linha por chave e versão de arquivo que corrigiu o valor vigente (BR-CDC-02).
select
    md5(cnpj || '|' || subclass_id || '|' || cast(reference_date as varchar) || '|' || new_file_sha256)
        as correction_key,
    cnpj,
    subclass_id,
    reference_date,
    cast(date_trunc('month', reference_date) as date) as reference_month_start,
    previous_file_sha256,
    new_file_sha256,
    max(changed_at) as changed_at,
    count(*) as changed_field_count,
    list_sort(list(field_name)) as changed_fields
from {{ ref('stg_fund_daily_changes') }}
group by cnpj, subclass_id, reference_date, previous_file_sha256, new_file_sha256
