"""Regras BR-VAL do informe diário como colunas do Spark: cada uma devolve código + regra ou nulo.

A ordem de avaliação é a da tabela BR-VAL: o primeiro código encontrado é o da rejeição e todos
os códigos da linha vão para o detalhe da quarentena.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as spark_functions

from finflow.contracts.fund_daily_layouts import LAYOUT_COLUMNS, SOURCE_DELIMITER
from finflow.silver.fund_daily.parsing import (
    INVALID_NUMBER,
    LAYOUT_COLUMN,
    NUMERIC_FIELDS,
    NUMERIC_FIELDS_BY_NAME,
    NUMERIC_OVERFLOW,
    has_valid_cnpj,
    is_blank,
)

KEEP_TRAILING_EMPTY_FIELDS = -1
EARLIEST_REFERENCE_DATE = date(2000, 1, 1)
VIOLATIONS_COLUMN = "violations"
DETAIL_SEPARATOR = "; "
FIELD_SEPARATOR = ", "
NATURAL_KEY_COLUMNS = ("cnpj", "subclass_id", "reference_date")
CSV_IDENTITY_COLUMNS = ("_source_file_sha256", "_csv_member")


@dataclass(frozen=True)
class RejectionRule:
    rule_id: str
    code: str


MALFORMED_LINE = RejectionRule("BR-VAL-01", "MALFORMED_LINE")
MISSING_REQUIRED_FIELD = RejectionRule("BR-VAL-02", "MISSING_REQUIRED_FIELD")
INVALID_CNPJ = RejectionRule("BR-VAL-03", "INVALID_CNPJ")
INVALID_DATE = RejectionRule("BR-VAL-04", "INVALID_DATE")
NUMERIC_OVERFLOW_RULE = RejectionRule("BR-VAL-05", NUMERIC_OVERFLOW)
INVALID_NUMBER_RULE = RejectionRule("BR-VAL-05", INVALID_NUMBER)
NON_POSITIVE_QUOTA = RejectionRule("BR-VAL-06", "NON_POSITIVE_QUOTA")
NEGATIVE_FLOW = RejectionRule("BR-VAL-07", "NEGATIVE_FLOW")
NEGATIVE_SHAREHOLDERS = RejectionRule("BR-VAL-08", "NEGATIVE_SHAREHOLDERS")
DUPLICATE_IN_FILE = RejectionRule("BR-VAL-10", "DUPLICATE_IN_FILE")

REQUIRED_TEXT_COLUMNS = {
    "cnpj": "cnpj_text",
    "reference_date": "reference_date_text",
    **{field.name: field.text_column for field in NUMERIC_FIELDS if field.is_required},
}


def violation(rule: RejectionRule, condition: Column, detail: Column) -> Column:
    """Struct (code, rule_id, detail) quando a condição vale; nulo quando a linha passa."""
    return spark_functions.when(
        spark_functions.coalesce(condition, spark_functions.lit(False)),
        spark_functions.struct(
            spark_functions.lit(rule.code).alias("code"),
            spark_functions.lit(rule.rule_id).alias("rule_id"),
            detail.alias("detail"),
        ),
    )


def check_malformed_line() -> Column:
    """BR-VAL-01 / BR-LAY-03: número de campos diferente do cabeçalho do layout."""
    field_count = spark_functions.size(
        spark_functions.split(
            spark_functions.col("_raw_line"), SOURCE_DELIMITER, KEEP_TRAILING_EMPTY_FIELDS
        )
    )
    expected_count = spark_functions.create_map(
        *[
            item
            for layout, columns in LAYOUT_COLUMNS.items()
            for item in (spark_functions.lit(layout.value), spark_functions.lit(len(columns)))
        ]
    )[spark_functions.col(LAYOUT_COLUMN)]
    detail = spark_functions.format_string(
        "%d campos, o layout tem %d", field_count, expected_count
    )
    return violation(MALFORMED_LINE, field_count != expected_count, detail)


def check_missing_required_fields() -> Column:
    """BR-VAL-02: cnpj, reference_date, quota_value e net_asset_value obrigatórios."""
    missing_names = _names_where(
        {name: is_blank(spark_functions.col(text)) for name, text in REQUIRED_TEXT_COLUMNS.items()}
    )
    return violation(
        MISSING_REQUIRED_FIELD,
        spark_functions.size(missing_names) > 0,
        spark_functions.array_join(missing_names, FIELD_SEPARATOR),
    )


def check_invalid_cnpj() -> Column:
    """BR-VAL-03 / BR-KEY-02; CNPJ ausente já é BR-VAL-02."""
    is_invalid = ~is_blank(spark_functions.col("cnpj_text")) & ~has_valid_cnpj(
        spark_functions.col("cnpj")
    )
    return violation(INVALID_CNPJ, is_invalid, spark_functions.col("cnpj_text"))


def check_invalid_date() -> Column:
    """BR-VAL-04: não parseia, antes de 2000-01-01, depois da data do arquivo ou fora do mês do CSV.

    A Silver recalcula por partição mensal da Bronze (BR-CDC-06); uma data de outro mês deixaria
    a mesma chave em duas partições. Nos 16 meses reais perfilados isso não acontece nenhuma vez.
    """
    reference_date = spark_functions.col("reference_date")
    date_text = spark_functions.col("reference_date_text")
    reasons = _names_where(
        {
            "não é uma data AAAA-MM-DD": reference_date.isNull(),
            "anterior a 2000-01-01": reference_date < spark_functions.lit(EARLIEST_REFERENCE_DATE),
            "posterior à data do arquivo": reference_date > spark_functions.col("file_date"),
            "fora do mês do CSV": spark_functions.col("reference_month")
            != spark_functions.col("_competence"),
        }
    )
    detail = spark_functions.concat_ws(
        ": ", date_text, spark_functions.array_join(reasons, FIELD_SEPARATOR)
    )
    return violation(
        INVALID_DATE, ~is_blank(date_text) & (spark_functions.size(reasons) > 0), detail
    )


def check_number_issue(rule: RejectionRule) -> Column:
    """BR-VAL-05 / BR-NUM-02: texto que não é número ou não cabe exato no contrato."""
    field_names = _names_where(
        {
            field.name: spark_functions.col(field.issue_column) == rule.code
            for field in NUMERIC_FIELDS
        }
    )
    return violation(
        rule,
        spark_functions.size(field_names) > 0,
        spark_functions.array_join(field_names, FIELD_SEPARATOR),
    )


def check_non_positive_quota() -> Column:
    """BR-VAL-06."""
    quota_value = spark_functions.col("quota_value")
    return violation(NON_POSITIVE_QUOTA, quota_value <= 0, quota_value.cast("string"))


def check_negative_flow() -> Column:
    """BR-VAL-07: captação ou resgate negativo."""
    field_names = _names_where(
        {name: spark_functions.col(name) < 0 for name in ("inflow", "outflow")}
    )
    return violation(
        NEGATIVE_FLOW,
        spark_functions.size(field_names) > 0,
        spark_functions.array_join(field_names, FIELD_SEPARATOR),
    )


def check_negative_shareholders() -> Column:
    """BR-VAL-08."""
    shareholders = spark_functions.col(NUMERIC_FIELDS_BY_NAME["shareholders"].name)
    return violation(NEGATIVE_SHAREHOLDERS, shareholders < 0, shareholders.cast("string"))


ROW_RULE_CHECKS: tuple[Callable[[], Column], ...] = (
    check_malformed_line,
    check_missing_required_fields,
    check_invalid_cnpj,
    check_invalid_date,
    lambda: check_number_issue(NUMERIC_OVERFLOW_RULE),
    lambda: check_number_issue(INVALID_NUMBER_RULE),
    check_non_positive_quota,
    check_negative_flow,
    check_negative_shareholders,
)


def with_row_violations(parsed_rows: DataFrame) -> DataFrame:
    """Aplica BR-VAL-01..08 e guarda todos os códigos encontrados, na ordem da tabela."""
    all_checks = spark_functions.array(*[check() for check in ROW_RULE_CHECKS])
    return parsed_rows.withColumn(
        VIOLATIONS_COLUMN, spark_functions.filter(all_checks, lambda item: item.isNotNull())
    )


def with_duplicates_in_file(rows: DataFrame) -> DataFrame:
    """BR-VAL-10 / BR-KEY-04: mesma chave na mesma versão mantém a primeira linha válida.

    Só disputam a chave as linhas que passaram nas demais regras: se a primeira ocorrência foi
    rejeitada por outro motivo, a seguinte é a que vale.
    """
    is_candidate = spark_functions.size(VIOLATIONS_COLUMN) == 0
    key_window = Window.partitionBy(
        *CSV_IDENTITY_COLUMNS, *NATURAL_KEY_COLUMNS, is_candidate
    ).orderBy("_line_number")
    kept_line_number = spark_functions.first("_line_number").over(key_window)
    duplicate = violation(
        DUPLICATE_IN_FILE,
        is_candidate & (spark_functions.row_number().over(key_window) > 1),
        spark_functions.format_string("chave repetida; mantida a linha %d", kept_line_number),
    )
    return rows.withColumn(
        VIOLATIONS_COLUMN,
        spark_functions.filter(
            spark_functions.concat(
                spark_functions.col(VIOLATIONS_COLUMN), spark_functions.array(duplicate)
            ),
            lambda item: item.isNotNull(),
        ),
    )


def with_rejection(rows: DataFrame) -> DataFrame:
    """Primeiro código vence; o detalhe lista todos, como "CODIGO: detalhe; ..."."""
    violations = spark_functions.col(VIOLATIONS_COLUMN)
    first_violation = violations.getItem(0)
    described = spark_functions.transform(
        violations,
        lambda item: spark_functions.concat_ws(": ", item["code"], item["detail"]),
    )
    return rows.select(
        "*",
        first_violation["code"].alias("rejection_code"),
        first_violation["rule_id"].alias("rule_id"),
        spark_functions.when(
            spark_functions.size(violations) > 0,
            spark_functions.array_join(described, DETAIL_SEPARATOR),
        ).alias("detail"),
        # BR-VAL-09: PL negativo é aceito (fundo alavancado ou em liquidação), só com flag.
        spark_functions.coalesce(
            spark_functions.col("net_asset_value") < 0, spark_functions.lit(False)
        ).alias("flag_negative_nav"),
    )


def validate(parsed_rows: DataFrame) -> DataFrame:
    return with_rejection(with_duplicates_in_file(with_row_violations(parsed_rows)))


def _names_where(conditions: dict[str, Column]) -> Column:
    """Array com os nomes cujas condições valem, na ordem dada."""
    return spark_functions.filter(
        spark_functions.array(
            *[
                spark_functions.when(
                    spark_functions.coalesce(condition, spark_functions.lit(False)),
                    spark_functions.lit(name),
                )
                for name, condition in conditions.items()
            ]
        ),
        lambda item: item.isNotNull(),
    )
