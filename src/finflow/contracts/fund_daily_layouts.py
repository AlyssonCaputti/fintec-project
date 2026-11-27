"""Layouts do informe diário da CVM, identificados pelo cabeçalho exato (BR-LAY-01)."""

import re
from enum import StrEnum

from finflow.common.errors import UnknownLayoutError

SOURCE_ENCODING = "latin-1"
SOURCE_DELIMITER = ";"
MONTHLY_MEMBER_PATTERN = re.compile(r"inf_diario_fi_(\d{4})(\d{2})\.csv$", re.IGNORECASE)


class FundDailyLayout(StrEnum):
    # Sem o tipo do fundo; observado nos CSVs anuais até 2020-03.
    V0_HISTORY = "V0_HISTORY"
    # Com o tipo do fundo; observado de 2020-04 (ainda dentro do ZIP anual) até 2023-11.
    V1_FUND = "V1_FUND"
    # A partir de 2023-12 (RCVM 175): classe e subclasse no lugar do fundo.
    V2_CLASS = "V2_CLASS"


_COMMON_COLUMNS = (
    "DT_COMPTC",
    "VL_TOTAL",
    "VL_QUOTA",
    "VL_PATRIM_LIQ",
    "CAPTC_DIA",
    "RESG_DIA",
    "NR_COTST",
)

LAYOUT_COLUMNS: dict[FundDailyLayout, tuple[str, ...]] = {
    FundDailyLayout.V0_HISTORY: ("CNPJ_FUNDO", *_COMMON_COLUMNS),
    FundDailyLayout.V1_FUND: ("TP_FUNDO", "CNPJ_FUNDO", *_COMMON_COLUMNS),
    FundDailyLayout.V2_CLASS: (
        "TP_FUNDO_CLASSE",
        "CNPJ_FUNDO_CLASSE",
        "ID_SUBCLASSE",
        *_COMMON_COLUMNS,
    ),
}

_LAYOUT_BY_COLUMNS = {columns: layout for layout, columns in LAYOUT_COLUMNS.items()}
KNOWN_COLUMN_NAMES = frozenset(column for columns in LAYOUT_COLUMNS.values() for column in columns)


def detect_layout(header_line: str) -> FundDailyLayout:
    columns = tuple(column.strip() for column in header_line.strip().split(SOURCE_DELIMITER))
    layout = _LAYOUT_BY_COLUMNS.get(columns)
    if layout is None:
        raise UnknownLayoutError(header_line, KNOWN_COLUMN_NAMES)
    return layout


def cnpj_column(layout: FundDailyLayout) -> str:
    return "CNPJ_FUNDO_CLASSE" if layout is FundDailyLayout.V2_CLASS else "CNPJ_FUNDO"


def subclass_column(layout: FundDailyLayout) -> str | None:
    return "ID_SUBCLASSE" if layout is FundDailyLayout.V2_CLASS else None


def competence_of_member(member_name: str, fallback_competence: str) -> str:
    """O ZIP anual traz um CSV por mês; cada um vai para a partição do seu mês."""
    match = MONTHLY_MEMBER_PATTERN.search(member_name)
    if match is None:
        return fallback_competence
    year, month = match.groups()
    return f"{year}-{month}"
