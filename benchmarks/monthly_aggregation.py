"""A tarefa medida: agregação mensal por série, com o mesmo SQL nas duas engines.

Entrada: CSVs do informe diário, lidos como texto e convertidos com TRY_CAST. Saída: uma linha por
série (CNPJ + subclasse) e mês, em Parquet. Dinheiro e cota ficam em DECIMAL, nunca float (BR-NUM).
"""

from benchmarks.input_files import InputCsv

DELIMITER = ";"
MONEY_TYPE = "decimal(20, 2)"
QUOTA_TYPE = "decimal(30, 12)"
TYPED_VIEW_NAME = "fund_daily"

# Só interpola constantes deste módulo, nunca texto vindo de fora.
AGGREGATION_SQL = f"""
select
    series_cnpj,
    series_subclass,
    date_trunc('month', reference_date) as reference_month,
    count(*) as report_days,
    sum(deposits) as total_deposits,
    sum(redemptions) as total_redemptions,
    max_by(net_asset_value, reference_date) as period_end_net_asset_value,
    max_by(quota_value, reference_date) as period_end_quota_value
from {TYPED_VIEW_NAME}
where reference_date is not null
group by series_cnpj, series_subclass, date_trunc('month', reference_date)
"""  # noqa: S608


def typed_select_sql(csv: InputCsv, raw_table: str) -> str:
    """SELECT que leva as colunas de texto de um CSV ao esquema único da tarefa."""
    # Arquivos antigos trazem espaços nas pontas; aparo antes de converter.
    subclass_expression = (
        f"coalesce(trim({csv.subclass_column}), '')" if csv.subclass_column else "''"
    )
    # Os nomes de coluna vêm do contrato dos layouts, não da entrada.
    return f"""
select
    trim({csv.cnpj_column}) as series_cnpj,
    {subclass_expression} as series_subclass,
    try_cast(trim(DT_COMPTC) as date) as reference_date,
    try_cast(trim(VL_PATRIM_LIQ) as {MONEY_TYPE}) as net_asset_value,
    try_cast(trim(VL_QUOTA) as {QUOTA_TYPE}) as quota_value,
    try_cast(trim(CAPTC_DIA) as {MONEY_TYPE}) as deposits,
    try_cast(trim(RESG_DIA) as {MONEY_TYPE}) as redemptions
from {raw_table}
"""  # noqa: S608
