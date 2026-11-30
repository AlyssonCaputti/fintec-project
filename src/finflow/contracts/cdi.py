"""Contrato da série 12 do SGS (CDI diário): texto vira Decimal, nunca float (BR-NUM-01)."""

import json
import re
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_EVEN, Context, Decimal
from enum import StrEnum

from finflow.common.errors import MalformedCdiSeriesError

DATE_FIELD = "data"
RATE_FIELD = "valor"
EXPECTED_FIELDS = frozenset({DATE_FIELD, RATE_FIELD})
SGS_DATE_PATTERN = re.compile(r"(\d{2})/(\d{2})/(\d{4})")

# silver.cdi_daily: daily_rate_pct DECIMAL(12,8) e daily_factor DECIMAL(20,16) (SPEC §5.4).
RATE_PRECISION = 12
RATE_SCALE = 8
FACTOR_SCALE = 16
RATE_QUANTUM = Decimal(1).scaleb(-RATE_SCALE)
FACTOR_QUANTUM = Decimal(1).scaleb(-FACTOR_SCALE)
RATE_INTEGER_DIGITS = RATE_PRECISION - RATE_SCALE
# [0-9] e não \d: \d também casa dígitos de outros alfabetos, que o Decimal aceitaria.
RATE_TEXT_PATTERN = re.compile(rf"[0-9]{{1,{RATE_INTEGER_DIGITS}}}(\.[0-9]{{1,{RATE_SCALE}}})?")
# Decimal sem sinal de qualquer tamanho: se não cabe no contrato, é estouro e não texto inválido.
PLAIN_DECIMAL_PATTERN = re.compile(r"[0-9]+(\.[0-9]+)?")
PERCENT = Decimal(100)
# Mesma precisão do DECIMAL(38, ...) dos cálculos intermediários (BR-NUM-03).
CALCULATION_CONTEXT = Context(prec=38, rounding=ROUND_HALF_EVEN)


class CdiEntryProblem(StrEnum):
    """Por que um item da série não cabe no contrato; o valor é o código de quarentena (BR-VAL)."""

    MALFORMED_LINE = "MALFORMED_LINE"
    INVALID_DATE = "INVALID_DATE"
    INVALID_NUMBER = "INVALID_NUMBER"
    NUMERIC_OVERFLOW = "NUMERIC_OVERFLOW"


@dataclass(frozen=True)
class CdiDailyRate:
    rate_date: date
    daily_rate_pct: Decimal
    daily_factor: Decimal


def parse_cdi_series(raw_json: str | bytes) -> list[CdiDailyRate]:
    """Converte a resposta do SGS em registros tipados; qualquer desvio do contrato é erro."""
    entries = load_cdi_entries(raw_json)
    rates = [parse_cdi_entry(entry, position) for position, entry in enumerate(entries)]
    _reject_repeated_dates(rates)
    return rates


def load_cdi_entries(raw_json: str | bytes) -> list[object]:
    """Lê a resposta do SGS como lista de itens crus; fora disso o arquivo inteiro é inválido."""
    try:
        # Número solto no JSON também vira Decimal, para nunca passar por float.
        entries = json.loads(raw_json, parse_float=Decimal, parse_int=Decimal)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise MalformedCdiSeriesError(f"JSON inválido: {error}") from error
    if not isinstance(entries, list):
        raise MalformedCdiSeriesError(f"esperava uma lista, veio {type(entries).__name__}")
    return entries


def parse_cdi_entry(entry: object, position: int) -> CdiDailyRate:
    if not isinstance(entry, dict) or set(entry) != EXPECTED_FIELDS:
        raise MalformedCdiSeriesError(
            "esperava um objeto só com 'data' e 'valor'", position, CdiEntryProblem.MALFORMED_LINE
        )
    daily_rate_pct = _parse_rate(entry[RATE_FIELD], position)
    return CdiDailyRate(
        rate_date=_parse_date(entry[DATE_FIELD], position),
        daily_rate_pct=daily_rate_pct,
        daily_factor=daily_factor_from_rate(daily_rate_pct),
    )


def daily_factor_from_rate(daily_rate_pct: Decimal) -> Decimal:
    """Fator do dia = 1 + taxa/100, em DECIMAL(20,16)."""
    factor = CALCULATION_CONTEXT.add(
        Decimal(1), CALCULATION_CONTEXT.divide(daily_rate_pct, PERCENT)
    )
    # Com a taxa limitada a 8 casas, o fator tem no máximo 10 casas decimais e cabe exato em 16:
    # o quantize só fixa a escala, não arredonda nada.
    return factor.quantize(FACTOR_QUANTUM, context=CALCULATION_CONTEXT)


def _parse_date(raw_date: object, position: int) -> date:
    match = SGS_DATE_PATTERN.fullmatch(raw_date) if isinstance(raw_date, str) else None
    if match is None:
        raise MalformedCdiSeriesError(
            f"data fora do formato dd/mm/aaaa: {raw_date!r}", position, CdiEntryProblem.INVALID_DATE
        )
    day, month, year = (int(part) for part in match.groups())
    try:
        return date(year, month, day)
    except ValueError as error:
        raise MalformedCdiSeriesError(
            f"data inexistente: {raw_date!r}", position, CdiEntryProblem.INVALID_DATE
        ) from error


def _parse_rate(raw_rate: object, position: int) -> Decimal:
    if not isinstance(raw_rate, str):
        raise MalformedCdiSeriesError(
            f"taxa deveria vir como texto: {raw_rate!r}", position, CdiEntryProblem.INVALID_NUMBER
        )
    # Valido o texto antes do Decimal, que aceitaria expoente, sinal, "_" e NaN.
    # Fora do formato não arredondo nem corto (BR-NUM-02): o valor precisa aparecer no erro.
    if not RATE_TEXT_PATTERN.fullmatch(raw_rate):
        raise MalformedCdiSeriesError(
            f"taxa fora do formato DECIMAL(12,8) sem sinal: {raw_rate!r}",
            position,
            _rate_problem(raw_rate),
        )
    return Decimal(raw_rate).quantize(RATE_QUANTUM, context=CALCULATION_CONTEXT)


def _rate_problem(raw_rate: str) -> CdiEntryProblem:
    if PLAIN_DECIMAL_PATTERN.fullmatch(raw_rate):
        return CdiEntryProblem.NUMERIC_OVERFLOW
    return CdiEntryProblem.INVALID_NUMBER


def _reject_repeated_dates(rates: list[CdiDailyRate]) -> None:
    occurrences_by_date = Counter(rate.rate_date for rate in rates)
    repeated_dates = sorted(day for day, total in occurrences_by_date.items() if total > 1)
    if repeated_dates:
        listed_dates = ", ".join(day.isoformat() for day in repeated_dates)
        raise MalformedCdiSeriesError(f"data repetida na série: {listed_dates}")
