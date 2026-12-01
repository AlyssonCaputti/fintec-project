"""Escolha dos CSVs mensais do informe diário e leitura do cabeçalho de cada um."""

from dataclasses import dataclass
from pathlib import Path

from finflow.contracts.fund_daily_layouts import (
    MONTHLY_MEMBER_PATTERN,
    SOURCE_ENCODING,
    FundDailyLayout,
    cnpj_column,
    detect_layout,
    subclass_column,
)


class BenchmarkInputError(Exception):
    """A entrada do benchmark não tem o que a tarefa precisa."""


@dataclass(frozen=True)
class InputCsv:
    path: Path
    layout: FundDailyLayout

    @property
    def cnpj_column(self) -> str:
        return cnpj_column(self.layout)

    @property
    def subclass_column(self) -> str | None:
        return subclass_column(self.layout)


def select_monthly_csvs(input_directory: Path, competence_count: int) -> list[InputCsv]:
    """Os `competence_count` CSVs mensais mais antigos da pasta, em ordem de competência."""
    candidates = sorted(
        path for path in input_directory.iterdir() if MONTHLY_MEMBER_PATTERN.search(path.name)
    )
    if len(candidates) < competence_count:
        raise BenchmarkInputError(
            f"pedi {competence_count} competências, mas {input_directory} tem {len(candidates)}"
        )
    return [InputCsv(path, _read_layout(path)) for path in candidates[:competence_count]]


def _read_layout(csv_path: Path) -> FundDailyLayout:
    with csv_path.open(encoding=SOURCE_ENCODING) as csv_file:
        return detect_layout(csv_file.readline())
