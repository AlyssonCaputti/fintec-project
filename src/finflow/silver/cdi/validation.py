"""Validação do CDI item a item: só o item inválido vai para a quarentena (BR-NUM-02, BR-VAL-05)."""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from finflow.common.errors import MalformedCdiSeriesError
from finflow.contracts.cdi import CdiDailyRate, CdiEntryProblem, load_cdi_entries, parse_cdi_entry

DUPLICATE_IN_FILE = "DUPLICATE_IN_FILE"
RULE_ID_BY_CODE = {
    CdiEntryProblem.MALFORMED_LINE: "BR-VAL-01",
    CdiEntryProblem.INVALID_DATE: "BR-VAL-04",
    CdiEntryProblem.INVALID_NUMBER: "BR-VAL-05",
    CdiEntryProblem.NUMERIC_OVERFLOW: "BR-VAL-05",
    DUPLICATE_IN_FILE: "BR-VAL-10",
}


@dataclass(frozen=True)
class CdiRejection:
    """Item da resposta do SGS que vai para a quarentena, com a posição na resposta."""

    position: int
    rejection_code: str
    rule_id: str
    detail: str
    raw_entry: str


@dataclass(frozen=True)
class CdiValidation:
    accepted: list[CdiDailyRate]
    rejected: list[CdiRejection]
    # Posição na resposta de cada item aceito, na mesma ordem de `accepted`.
    accepted_positions: list[int]


def validate_cdi_entries(raw_json: str | bytes) -> CdiValidation:
    """Aceita os itens que cabem no contrato; resposta que não é uma lista continua sendo erro."""
    return validate_cdi_items(load_cdi_entries(raw_json))


def validate_cdi_items(entries: Sequence[object]) -> CdiValidation:
    """Mesma validação sobre itens já lidos; a data repetida vale a primeira ocorrência."""
    accepted: list[CdiDailyRate] = []
    accepted_positions: list[int] = []
    rejected: list[CdiRejection] = []
    accepted_dates: set[date] = set()
    for position, entry in enumerate(entries):
        try:
            rate = parse_cdi_entry(entry, position)
        except MalformedCdiSeriesError as error:
            rejected.append(_rejection(position, entry, str(error.problem), error.reason))
            continue
        if rate.rate_date in accepted_dates:
            reason = f"data {rate.rate_date.isoformat()} já veio antes na resposta"
            rejected.append(_rejection(position, entry, DUPLICATE_IN_FILE, reason))
            continue
        accepted_dates.add(rate.rate_date)
        accepted.append(rate)
        accepted_positions.append(position)
    return CdiValidation(accepted, rejected, accepted_positions)


def _rejection(position: int, entry: object, code: str, detail: str) -> CdiRejection:
    return CdiRejection(
        position=position,
        rejection_code=code,
        rule_id=RULE_ID_BY_CODE[code],
        detail=detail,
        # Valor cru como veio; o Decimal serializa sem passar por float.
        raw_entry=json.dumps(entry, ensure_ascii=False, default=str),
    )
