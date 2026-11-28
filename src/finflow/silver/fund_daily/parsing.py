"""Do texto da Bronze aos tipos da Silver: layouts unificados, CNPJ, datas e números exatos.

Tudo aqui é expressão nativa do Spark: nada de UDF Python, nada de float/double e nenhum
schema inferido (BR-NUM-01, BR-LAY-04). Valor que não parseia fica nulo e a validação decide.
"""

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import DataType, DecimalType, IntegerType

from finflow.contracts.cnpj import (
    CHARACTER_VALUE_OFFSET,
    CHECK_DIGIT_MODULUS,
    CNPJ_LENGTH,
    CNPJ_PATTERN,
    FIRST_DIGIT_WEIGHTS,
    FORMATTING_CHARACTERS,
    SECOND_DIGIT_WEIGHTS,
    SMALLEST_SUBTRACTED_REMAINDER,
)
from finflow.contracts.fund_daily_layouts import FundDailyLayout

LAYOUT_COLUMN = "_layout"
EMPTY_SUBCLASS_ID = ""
INVALID_NUMBER = "INVALID_NUMBER"
NUMERIC_OVERFLOW = "NUMERIC_OVERFLOW"

# O \s do Java só pega espaço ASCII; com (?U) ele segue o Unicode, como o \s do Python que o
# contracts.cnpj usa. Os separadores \x1C–\x1F o Python trata como espaço e o Java não.
SPARK_FORMATTING_CHARACTERS = "(?U)" + FORMATTING_CHARACTERS.pattern.replace("]", r"\x1C-\x1F]")
SPARK_CNPJ_PATTERN = f"^{CNPJ_PATTERN.pattern}$"
ONLY_DIGITS_PATTERN = "^[0-9]+$"
REPEATED_CHARACTER_PATTERN = r"^(.)\1*$"
CNPJ_BASE_LENGTH = len(FIRST_DIGIT_WEIGHTS)

# [0-9] e não \d, sem sinal de +, expoente ou separador de milhar: a CVM publica "-1234.56".
NUMBER_TEXT_PATTERN = r"^-?[0-9]+(\.[0-9]+)?$"
INTEGER_TEXT_PATTERN = r"^-?[0-9]+$"
SIGNIFICANT_INTEGER_DIGITS_PATTERN = r"^-?0*([0-9]*)"
DATE_TEXT_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
YEAR_SLICE = (1, 4)
MONTH_SLICE = (6, 2)
DAY_SLICE = (9, 2)
MONTH_FORMAT = "yyyy-MM"

MONEY_TYPE = DecimalType(17, 2)
QUOTA_TYPE = DecimalType(27, 12)
INTEGER_DIGIT_LIMIT = 10
INTEGER_MINIMUM = -(2**31)
INTEGER_MAXIMUM = 2**31 - 1


@dataclass(frozen=True)
class NumericField:
    """Coluna numérica do contrato (SPEC §5.2) e de onde ela vem na CVM."""

    name: str
    source_column: str
    data_type: DataType
    is_required: bool = False

    @property
    def text_column(self) -> str:
        return f"{self.name}_text"

    @property
    def issue_column(self) -> str:
        return f"{self.name}_number_issue"


NUMERIC_FIELDS = (
    NumericField("total_value", "VL_TOTAL", MONEY_TYPE),
    NumericField("quota_value", "VL_QUOTA", QUOTA_TYPE, is_required=True),
    NumericField("net_asset_value", "VL_PATRIM_LIQ", MONEY_TYPE, is_required=True),
    NumericField("inflow", "CAPTC_DIA", MONEY_TYPE),
    NumericField("outflow", "RESG_DIA", MONEY_TYPE),
    NumericField("shareholders", "NR_COTST", IntegerType()),
)
NUMERIC_FIELDS_BY_NAME = {field.name: field for field in NUMERIC_FIELDS}


def parse_bronze_rows(bronze_rows: DataFrame) -> DataFrame:
    """Unifica V0/V1/V2 e acrescenta as colunas tipadas, mantendo o texto para a validação."""
    unified_rows = unify_layouts(bronze_rows)
    return unified_rows.select(
        "*",
        normalized_cnpj(spark_functions.col("cnpj_text")).alias("cnpj"),
        parsed_date(spark_functions.col("reference_date_text")).alias("reference_date"),
        *[
            number_text_issue(spark_functions.col(field.text_column), field.data_type).alias(
                field.issue_column
            )
            for field in NUMERIC_FIELDS
        ],
        *[parsed_number(field).alias(field.name) for field in NUMERIC_FIELDS],
    ).withColumn(
        "reference_month",
        spark_functions.date_format(spark_functions.col("reference_date"), MONTH_FORMAT),
    )


def unify_layouts(bronze_rows: DataFrame) -> DataFrame:
    """BR-LAY-02: V0 sem tipo, V1 com TP_FUNDO, V2 com classe e subclasse."""
    layout = spark_functions.col(LAYOUT_COLUMN)
    is_class_layout = layout == FundDailyLayout.V2_CLASS.value
    fund_type = spark_functions.when(
        layout == FundDailyLayout.V1_FUND.value, spark_functions.col("TP_FUNDO")
    ).when(is_class_layout, spark_functions.col("TP_FUNDO_CLASSE"))
    cnpj_text = spark_functions.when(
        is_class_layout, spark_functions.col("CNPJ_FUNDO_CLASSE")
    ).otherwise(spark_functions.col("CNPJ_FUNDO"))
    subclass_id = spark_functions.when(
        is_class_layout,
        spark_functions.coalesce(
            spark_functions.col("ID_SUBCLASSE"), spark_functions.lit(EMPTY_SUBCLASS_ID)
        ),
    ).otherwise(spark_functions.lit(EMPTY_SUBCLASS_ID))
    return bronze_rows.select(
        "*",
        fund_type.alias("fund_type"),
        cnpj_text.alias("cnpj_text"),
        subclass_id.alias("subclass_id"),
        spark_functions.col("DT_COMPTC").alias("reference_date_text"),
        *[
            spark_functions.col(field.source_column).alias(field.text_column)
            for field in NUMERIC_FIELDS
        ],
    )


def is_blank(text: Column) -> Column:
    return text.isNull() | (text == "")


def normalized_cnpj(raw_cnpj: Column) -> Column:
    """BR-KEY-01, mesma regra de contracts.cnpj.normalize_cnpj, em expressão do Spark."""
    without_mask = spark_functions.upper(
        spark_functions.regexp_replace(raw_cnpj, SPARK_FORMATTING_CHARACTERS, "")
    )
    # O lpad do Spark corta texto mais longo que o tamanho pedido; o zfill do Python não.
    is_short_numeric = without_mask.rlike(ONLY_DIGITS_PATTERN) & (
        spark_functions.length(without_mask) < CNPJ_LENGTH
    )
    return spark_functions.when(
        is_short_numeric, spark_functions.lpad(without_mask, CNPJ_LENGTH, "0")
    ).otherwise(without_mask)


def has_valid_cnpj(normalized: Column) -> Column:
    """BR-KEY-02: formato alfanumérico, sem sequência repetida e com os dois DVs certos."""
    base_characters = [
        spark_functions.substring(normalized, position, 1)
        for position in range(1, CNPJ_BASE_LENGTH + 1)
    ]
    first_digit = _check_digit(_character_values(base_characters), FIRST_DIGIT_WEIGHTS)
    second_digit = _check_digit(
        [*_character_values(base_characters), first_digit], SECOND_DIGIT_WEIGHTS
    )
    informed_digits = spark_functions.substring(normalized, CNPJ_BASE_LENGTH + 1, 2)
    expected_digits = spark_functions.concat(
        first_digit.cast("string"), second_digit.cast("string")
    )
    return spark_functions.coalesce(
        normalized.rlike(SPARK_CNPJ_PATTERN)
        & ~normalized.rlike(REPEATED_CHARACTER_PATTERN)
        & (informed_digits == expected_digits),
        spark_functions.lit(False),
    )


def _character_values(characters: list[Column]) -> list[Column]:
    # No alfanumérico, cada caractere vale o código ASCII menos 48, como no contracts.cnpj.
    return [spark_functions.ascii(character) - CHARACTER_VALUE_OFFSET for character in characters]


def _check_digit(character_values: list[Column], weights: tuple[int, ...]) -> Column:
    weighted_sum = sum(
        (value * weight for value, weight in zip(character_values, weights, strict=True)),
        spark_functions.lit(0),
    )
    remainder = weighted_sum % CHECK_DIGIT_MODULUS
    return spark_functions.when(remainder < SMALLEST_SUBTRACTED_REMAINDER, 0).otherwise(
        CHECK_DIGIT_MODULUS - remainder
    )


def parsed_date(date_text: Column) -> Column:
    """AAAA-MM-DD que existe no calendário; o resto vira nulo (BR-VAL-04).

    Uso make_date em vez de to_date: com o parser do Spark 3, "2026-10-32" levanta erro de
    upgrade do parser em vez de devolver nulo. Com ANSI desligado, make_date devolve nulo.
    """
    return spark_functions.when(
        date_text.rlike(DATE_TEXT_PATTERN),
        spark_functions.make_date(
            date_text.substr(*YEAR_SLICE).cast("int"),
            date_text.substr(*MONTH_SLICE).cast("int"),
            date_text.substr(*DAY_SLICE).cast("int"),
        ),
    )


def number_text_issue(number_text: Column, data_type: DataType) -> Column:
    """INVALID_NUMBER, NUMERIC_OVERFLOW ou nulo se o texto cabe exato no tipo (BR-NUM-02)."""
    if isinstance(data_type, DecimalType):
        is_well_formed = number_text.rlike(NUMBER_TEXT_PATTERN)
        overflows = _overflows_decimal(number_text, data_type)
    else:
        is_well_formed = number_text.rlike(INTEGER_TEXT_PATTERN)
        overflows = _overflows_integer(number_text)
    return (
        spark_functions.when(is_blank(number_text), spark_functions.lit(None).cast("string"))
        .when(~is_well_formed, spark_functions.lit(INVALID_NUMBER))
        .when(overflows, spark_functions.lit(NUMERIC_OVERFLOW))
    )


def _significant_integer_digits(number_text: Column) -> Column:
    return spark_functions.length(
        spark_functions.regexp_extract(number_text, SIGNIFICANT_INTEGER_DIGITS_PATTERN, 1)
    )


def _overflows_decimal(number_text: Column, data_type: DecimalType) -> Column:
    # Zeros à direita além da escala cabem exatos; qualquer outro dígito exigiria arredondar.
    digits_beyond_scale = spark_functions.regexp_extract(
        number_text, rf"\.[0-9]{{{data_type.scale}}}([0-9]*)$", 1
    )
    integer_digit_limit = data_type.precision - data_type.scale
    return (_significant_integer_digits(number_text) > integer_digit_limit) | (
        digits_beyond_scale.rlike("[1-9]")
    )


def _overflows_integer(number_text: Column) -> Column:
    bounded_value = number_text.cast(DecimalType(INTEGER_DIGIT_LIMIT, 0))
    return (
        _significant_integer_digits(number_text) > INTEGER_DIGIT_LIMIT
    ) | ~bounded_value.between(INTEGER_MINIMUM, INTEGER_MAXIMUM)


def parsed_number(field: NumericField) -> Column:
    """Cast de string para DECIMAL é exato (BigDecimal), e só acontece com texto já validado."""
    number_text = spark_functions.col(field.text_column)
    is_castable = ~is_blank(number_text) & number_text_issue(number_text, field.data_type).isNull()
    return spark_functions.when(is_castable, number_text.cast(field.data_type))
