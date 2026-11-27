"""Arredondamento de apresentação ROUND_HALF_EVEN do macro `round_half_even` (BR-NUM-03)."""

import json
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest

from tests.dbt_project.dbt_runner import DbtWorkspace, run_dbt

pytestmark = pytest.mark.dbt

# Empates em pares e ímpares, positivos e negativos: half-up e half-even divergem em vários.
TIE_AND_NEAR_TIE_VALUES = [
    "0.125",
    "0.135",
    "0.145",
    "2.675",
    "-0.125",
    "-0.135",
    "0.005",
    "0.015",
    "-0.005",
    "-0.015",
    "0.1250000001",
    "0.1249999999",
    "-0.1250000001",
    "1234567890123.455",
    "1234567890123.465",
]
CENTS = Decimal("0.01")


def test_macro_rounds_ties_to_even_and_never_through_double_br_num_03(tmp_path: Path) -> None:
    workspace = DbtWorkspace(
        export_directory=tmp_path / "export",
        warehouse_path=tmp_path / "inline.duckdb",
        target_directory=tmp_path / "target",
        log_directory=tmp_path / "logs",
    )
    selects = " union all ".join(
        f"select '{value}' as input_value, "
        + "{{ round_half_even('cast("
        + value
        + " as decimal(38, 20))') }} as rounded"
        for value in TIE_AND_NEAR_TIE_VALUES
    )

    output = run_dbt(
        workspace, "show", "--quiet", "--output", "json", "--limit", "100", "--inline", selects
    )

    rows = json.loads(output[output.index("{") :], parse_float=Decimal)["show"]
    actual = {row["input_value"]: row["rounded"] for row in rows}
    expected = {
        value: Decimal(value).quantize(CENTS, rounding=ROUND_HALF_EVEN)
        for value in TIE_AND_NEAR_TIE_VALUES
    }
    assert actual == expected
    half_up = {
        value: Decimal(value).quantize(CENTS, rounding=ROUND_HALF_UP)
        for value in TIE_AND_NEAR_TIE_VALUES
    }
    assert half_up != expected, "o conjunto precisa distinguir half-even de half-up"
