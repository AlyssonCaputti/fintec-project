"""Seleção dos CSVs mensais e detecção do layout de cada um."""

from pathlib import Path

import pytest

from benchmarks.input_files import BenchmarkInputError, select_monthly_csvs
from finflow.contracts.fund_daily_layouts import FundDailyLayout

FIXTURES_DIRECTORY = Path(__file__).resolve().parents[1] / "fixtures" / "bronze"


def test_selects_the_oldest_competences_first() -> None:
    csvs = select_monthly_csvs(FIXTURES_DIRECTORY, 2)

    assert [csv.path.name for csv in csvs] == [
        "inf_diario_fi_202003.csv",
        "inf_diario_fi_202004.csv",
    ]


def test_each_csv_carries_its_own_layout() -> None:
    csvs = select_monthly_csvs(FIXTURES_DIRECTORY, 3)

    assert [csv.layout for csv in csvs] == [
        FundDailyLayout.V0_HISTORY,
        FundDailyLayout.V1_FUND,
        FundDailyLayout.V2_CLASS,
    ]
    assert [csv.cnpj_column for csv in csvs] == ["CNPJ_FUNDO", "CNPJ_FUNDO", "CNPJ_FUNDO_CLASSE"]
    assert [csv.subclass_column for csv in csvs] == [None, None, "ID_SUBCLASSE"]


def test_ignores_files_that_are_not_monthly_reports() -> None:
    csvs = select_monthly_csvs(FIXTURES_DIRECTORY, 3)

    assert "unknown_header.csv" not in {csv.path.name for csv in csvs}


def test_asking_for_more_competences_than_available_is_an_explicit_error() -> None:
    with pytest.raises(BenchmarkInputError, match="tem 3"):
        select_monthly_csvs(FIXTURES_DIRECTORY, 4)
