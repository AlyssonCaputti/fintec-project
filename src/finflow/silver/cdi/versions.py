"""Versões do CDI de uma competência: o que vale por dia e o que fica fora do mês (BR-CDC-03)."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import date

from finflow.contracts.cdi import CdiDailyRate
from finflow.silver.cdi.validation import CdiRejection, CdiValidation

# Nome da entidade em silver_consumptions e na quarentena; a fonte é a do catálogo da extração.
CDI_ENTITY = "cdi_daily"
CDI_SOURCES = ("cdi_daily_rate",)
INVALID_DATE_CODE = "INVALID_DATE"
INVALID_DATE_RULE_ID = "BR-VAL-04"


@dataclass(frozen=True)
class CdiVersionItems:
    """Itens de uma versão do arquivo já validados; line_numbers[i] é a linha do item i."""

    source_file_sha256: str
    csv_member: str
    line_numbers: list[int]
    validation: CdiValidation


@dataclass(frozen=True)
class CurrentCdiRate:
    rate: CdiDailyRate
    source_file_sha256: str
    line_number: int


def select_current_rates(versions_by_arrival: Sequence[CdiVersionItems]) -> list[CurrentCdiRate]:
    """Para cada dia vale a taxa da versão mais recente que a aceitou (retificação do BCB).

    Dia que só uma versão antiga trouxe continua valendo: item rejeitado na versão nova não
    apaga a taxa que já estava correta.
    """
    current_by_date: dict[date, CurrentCdiRate] = {}
    for version in versions_by_arrival:
        validation = version.validation
        for position, rate in zip(validation.accepted_positions, validation.accepted, strict=True):
            existing = current_by_date.get(rate.rate_date)
            if existing is not None and existing.rate == rate:
                # Taxa igual não muda nada (BR-CDC-02): a origem continua sendo a primeira versão.
                continue
            current_by_date[rate.rate_date] = CurrentCdiRate(
                rate, version.source_file_sha256, version.line_numbers[position]
            )
    return sorted(current_by_date.values(), key=lambda item: item.rate.rate_date)


def keep_dates_inside_competence(version: CdiVersionItems, competence: str) -> CdiVersionItems:
    """Data fora do mês da competência vira INVALID_DATE, como no informe (BR-VAL-04)."""
    validation = version.validation
    accepted: list[CdiDailyRate] = []
    accepted_positions: list[int] = []
    rejected = list(validation.rejected)
    for position, rate in zip(validation.accepted_positions, validation.accepted, strict=True):
        if rate.rate_date.strftime("%Y-%m") == competence:
            accepted.append(rate)
            accepted_positions.append(position)
        else:
            rejected.append(_outside_competence(position, rate, competence))
    return replace(version, validation=CdiValidation(accepted, rejected, accepted_positions))


def _outside_competence(position: int, rate: CdiDailyRate, competence: str) -> CdiRejection:
    return CdiRejection(
        position=position,
        rejection_code=INVALID_DATE_CODE,
        rule_id=INVALID_DATE_RULE_ID,
        detail=f"data {rate.rate_date.isoformat()} fora da competência {competence}",
        raw_entry=f'{{"data": "{rate.rate_date.strftime("%d/%m/%Y")}"}}',
    )
