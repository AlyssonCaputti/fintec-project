"""Contrato da série 12 do SGS (CDI diário): texto vira Decimal, nunca float (BR-NUM-01)."""

import json
import re
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_EVEN, Context, Decimal, InvalidOperation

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
RATE_INTEGER_LIMIT = Decimal(10) ** (RATE_PRECISION - RATE_SCALE)
PERCENT = Decimal(100)
# Mesma precisão do DECIMAL(38, ...) dos cálculos intermediários (BR-NUM-03).
CALCULATION_CONTEXT = Context(prec=38, rounding=ROUND_HALF_EVEN)


@dataclass(frozen=True)
class CdiDailyRate:
    rate_date: date
    daily_rate_pct: Decimal
    daily_factor: Decimal


def parse_cdi_series(raw_json: str | bytes) -> list[CdiDailyRate]:
    """Converte a resposta do SGS em registros tipados; qualquer desvio do contrato é erro."""
    try:
        # Número solto no JSON também vira Decimal, para nunca passar por float.
        entries = json.loads(raw_json, parse_float=Decimal, parse_int=Decimal)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise MalformedCdiSeriesError(f"JSON inválido: {error}") from error
    if not isinstance(entries, list):
        raise MalformedCdiSeriesError(f"esperava uma lista, veio {type(entries).__name__}")
    rates = [parse_cdi_entry(entry, position) for position, entry in enumerate(entries)]
    _reject_repeated_dates(rates)
    return rates


def parse_cdi_entry(entry: object, position: int) -> CdiDailyRate:
    if not isinstance(entry, dict) or set(entry) != EXPECTED_FIELDS:
        raise MalformedCdiSeriesError("esperava um objeto só com 'data' e 'valor'", position)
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
    # Com a taxa limitada a 8 casas, o fator tem no máximo 10 e cabe exato em 16:
    # o quantize só fixa a escala, não arredonda nada.
    return factor.quantize(FACTOR_QUANTUM, context=CALCULATION_CONTEXT)


def _parse_date(raw_date: object, position: int) -> date:
    match = SGS_DATE_PATTERN.fullmatch(raw_date) if isinstance(raw_date, str) else None
    if match is None:
        raise MalformedCdiSeriesError(f"data fora do formato dd/mm/aaaa: {raw_date!r}", position)
    day, month, year = (int(part) for part in match.groups())
    try:
        return date(year, month, day)
    except ValueError as error:
        raise MalformedCdiSeriesError(f"data inexistente: {raw_date!r}", position) from error


def _parse_rate(raw_rate: object, position: int) -> Decimal:
    if not isinstance(raw_rate, str):
        raise MalformedCdiSeriesError(f"taxa deveria vir como texto: {raw_rate!r}", position)
    try:
        rate = Decimal(raw_rate.strip())
    except InvalidOperation as error:
        raise MalformedCdiSeriesError(f"taxa não numérica: {raw_rate!r}", position) from error
    if not rate.is_finite():
        raise MalformedCdiSeriesError(f"taxa não finita: {raw_rate!r}", position)
    if not _fits_rate_precision(rate):
        # Sem arredondar na entrada (BR-NUM-02): o valor fora do contrato precisa aparecer.
        raise MalformedCdiSeriesError(f"taxa não cabe em DECIMAL(12,8): {raw_rate!r}", position)
    return rate.quantize(RATE_QUANTUM)


def _fits_rate_precision(rate: Decimal) -> bool:
    # Zeros à direita ("0.0507880000") não contam como casas decimais de verdade.
    exponent = rate.normalize().as_tuple().exponent
    has_allowed_scale = isinstance(exponent, int) and exponent >= -RATE_SCALE
    return has_allowed_scale and abs(rate) < RATE_INTEGER_LIMIT


def _reject_repeated_dates(rates: list[CdiDailyRate]) -> None:
    occurrences_by_date = Counter(rate.rate_date for rate in rates)
    repeated_dates = sorted(day for day, total in occurrences_by_date.items() if total > 1)
    if repeated_dates:
        listed_dates = ", ".join(day.isoformat() for day in repeated_dates)
        raise MalformedCdiSeriesError(f"data repetida na série: {listed_dates}")
