"""Amostra real do informe diário usada como base limpa das fixtures de falha (BR-FIX-01).

Origem: `inf_diario_fi_202610.csv`, publicado pela CVM e baixado em 2026-11-28. Copiei as linhas
como vieram (latin-1, `;`, CRLF, CNPJ com máscara) de 10 séries em 10 dias úteis consecutivos,
de 2026-10-01 a 2026-10-15 (12/10 é feriado): 8 classes sem subclasse, de três tipos diferentes,
e 2 subclasses da mesma classe. Escolhi séries com PL abaixo de R$ 50 milhões, com captação ou
resgate na maioria dos dias e em que a identidade do PL (BR-REC) fecha com |divergência| até
R$ 1,00 em todos os dias — assim, qualquer divergência numa fixture é a que foi injetada.
"""

from dataclasses import dataclass
from pathlib import Path

from finflow.contracts.cnpj import normalize_cnpj
from finflow.contracts.fund_daily_layouts import (
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    FundDailyLayout,
    detect_layout,
)

BASE_SAMPLE_PATH = (
    Path(__file__).resolve().parent.parent
    / "fixtures"
    / "fund_daily_report"
    / "inf_diario_fi_202610_sample.csv"
)
BASE_SAMPLE_COMPETENCE = "2026-10"


class BaseSampleError(Exception):
    """A amostra base não está no formato esperado."""


@dataclass(frozen=True)
class NaturalKey:
    """Chave natural do informe (BR-KEY-03), com o CNPJ já normalizado."""

    cnpj: str
    subclass_id: str
    reference_date: str

    def as_dict(self) -> dict[str, str]:
        return {
            "cnpj": self.cnpj,
            "subclass_id": self.subclass_id,
            "reference_date": self.reference_date,
        }


@dataclass(frozen=True)
class FundDailyRow:
    """Uma linha do informe com os campos em texto, exatamente como aparecem no CSV."""

    fund_type: str
    cnpj: str
    subclass_id: str
    reference_date: str
    total_value: str
    quota_value: str
    net_asset_value: str
    inflow: str
    outflow: str
    shareholders: str
    extra_fields: tuple[str, ...] = ()

    @property
    def series_key(self) -> tuple[str, str]:
        return (normalize_cnpj(self.cnpj), self.subclass_id)

    @property
    def natural_key(self) -> NaturalKey:
        return NaturalKey(normalize_cnpj(self.cnpj), self.subclass_id, self.reference_date)


def load_base_rows(sample_path: Path = BASE_SAMPLE_PATH) -> tuple[FundDailyRow, ...]:
    """Lê a amostra base no layout V2, sem converter nenhum valor (BR-LAY-04)."""
    lines = sample_path.read_bytes().decode(SOURCE_ENCODING).splitlines()
    if not lines or detect_layout(lines[0]) is not FundDailyLayout.V2_CLASS:
        raise BaseSampleError(f"a amostra base precisa estar no layout V2: {sample_path.name}")
    return tuple(FundDailyRow(*line.split(SOURCE_DELIMITER)) for line in lines[1:])


def group_rows_by_series(
    rows: tuple[FundDailyRow, ...],
) -> dict[tuple[str, str], tuple[FundDailyRow, ...]]:
    """Agrupa por (cnpj, subclass_id) mantendo a ordem de data de cada série."""
    rows_by_series: dict[tuple[str, str], list[FundDailyRow]] = {}
    for row in rows:
        rows_by_series.setdefault(row.series_key, []).append(row)
    return {
        series_key: tuple(sorted(series_rows, key=lambda row: row.reference_date))
        for series_key, series_rows in sorted(rows_by_series.items())
    }
