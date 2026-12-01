"""A agregação mensal do DuckDB confere com um cálculo independente em Python (Decimal)."""

import csv
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import pytest

from benchmarks.input_files import select_monthly_csvs

pytest.importorskip("duckdb", reason="precisa de requirements/dbt.lock (make setup-dbt)")

from benchmarks.duckdb_engine import run_duckdb  # noqa: E402

pytestmark = pytest.mark.dbt

FIXTURES_DIRECTORY = Path(__file__).resolve().parents[1] / "fixtures" / "bronze"
COMPETENCE_COUNT = 3


def expected_monthly_figures() -> tuple[int, int, Decimal]:
    """Linhas lidas, grupos série × mês e soma das captações, direto dos CSVs."""
    deposits_by_group: dict[tuple[str, str, str], Decimal] = defaultdict(Decimal)
    input_rows = 0
    for csv_file in select_monthly_csvs(FIXTURES_DIRECTORY, COMPETENCE_COUNT):
        with csv_file.path.open(encoding="latin-1", newline="") as handle:
            for row in csv.DictReader(handle, delimiter=";"):
                input_rows += 1
                group = (
                    row[csv_file.cnpj_column],
                    row.get("ID_SUBCLASSE", ""),
                    row["DT_COMPTC"][:7],
                )
                deposits_by_group[group] += Decimal(row["CAPTC_DIA"])
    return input_rows, len(deposits_by_group), sum(deposits_by_group.values(), Decimal(0))


def test_monthly_aggregation_matches_the_python_oracle(tmp_path: Path) -> None:
    csvs = select_monthly_csvs(FIXTURES_DIRECTORY, COMPETENCE_COUNT)
    expected_input_rows, expected_groups, expected_deposits = expected_monthly_figures()

    result = run_duckdb(csvs, tmp_path)

    assert result.input_rows == expected_input_rows
    assert result.output_rows == expected_groups
    assert Decimal(result.total_deposits) == expected_deposits
    assert result.transform_seconds > 0
