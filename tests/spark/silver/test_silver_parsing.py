"""Expressões de CNPJ do Spark contra o contracts.cnpj, caso a caso (BR-KEY-01, BR-KEY-02)."""

from typing import Any

import pytest
from pyspark.sql import functions as spark_functions

from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.silver.fund_daily.parsing import has_valid_cnpj, normalized_cnpj

pytestmark = pytest.mark.spark

# CNPJ alfanumérico válido: base 12ABC34501DE com os DVs da regra ASCII − 48.
ALPHANUMERIC_CNPJ = "12ABC34501DE35"

# Espaço não separável e dígitos sobrescritos: o Python trata como espaço/dígito.
NO_BREAK_SPACE = chr(0xA0)
SUPERSCRIPT_DIGITS = chr(0xB2) + chr(0xB3)

CNPJ_PARITY_INPUTS = [
    "00.793.947/0001-05",
    "00793947000105",
    "793947000105",
    "00.793.947/0001-06",
    "11111111111111",
    "12.ABC.345/01DE-35",
    ALPHANUMERIC_CNPJ,
    ALPHANUMERIC_CNPJ.lower(),
    " 00.793.947/0001-05" + NO_BREAK_SPACE,
    "00.793.947/0001-05\x1c",
    "007939470001055",
    SUPERSCRIPT_DIGITS,
    "",
]


def test_spark_cnpj_rules_match_the_contract_br_key_01_02(spark: Any) -> None:
    """A expressão do Spark e o contracts.cnpj precisam concordar, inclusive nos casos raros."""
    rows = spark.createDataFrame([(text,) for text in CNPJ_PARITY_INPUTS], "raw_cnpj string")
    normalized = rows.select(
        "raw_cnpj", normalized_cnpj(spark_functions.col("raw_cnpj")).alias("normalized")
    )
    results = normalized.select(
        "raw_cnpj", "normalized", has_valid_cnpj(spark_functions.col("normalized")).alias("valid")
    ).collect()

    for row in results:
        expected_normalized = normalize_cnpj(row["raw_cnpj"])
        expected_valid = has_valid_check_digits(expected_normalized)
        assert row["valid"] is expected_valid, row["raw_cnpj"]
        if expected_valid:
            assert row["normalized"] == expected_normalized, row["raw_cnpj"]
