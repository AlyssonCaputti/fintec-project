-- A partição do export tem de ser o mês da data de competência de cada linha.
select
    cnpj,
    subclass_id,
    reference_date,
    partition_month
from {{ ref('stg_fund_daily') }}
where partition_month <> strftime(reference_date, '%Y-%m')
