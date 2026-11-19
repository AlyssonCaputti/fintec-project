"""Perfil do CDI diário: dias com taxa, faixa de taxa e dias úteis sem publicação."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from finflow.common.errors import MalformedCdiSeriesError
from finflow.contracts.cdi import CdiDailyRate, parse_cdi_series
from finflow.extract.competence import YearMonth

SATURDAY = 5
ONE_DAY = timedelta(days=1)


@dataclass(frozen=True)
class CdiFileProfile:
    competence: str
    source_sha256: str
    day_count: int = 0
    first_date: date | None = None
    last_date: date | None = None
    min_rate_pct: Decimal | None = None
    max_rate_pct: Decimal | None = None
    weekend_dates: tuple[date, ...] = ()
    weekdays_without_rate: tuple[date, ...] = ()
    unreadable_reason: str | None = None


def profile_cdi_files(json_paths: Iterable[Path]) -> list[CdiFileProfile]:
    """Perfila cada versão de arquivo; a lacuna é medida até a última data publicada."""
    parsed_files = [_parse_file(json_path) for json_path in sorted(json_paths)]
    published_dates = [rate.rate_date for _, rates, _ in parsed_files if rates for rate in rates]
    # Sem esse teto, os dias úteis do mês corrente que ainda não chegaram contariam como lacuna.
    last_published_date = max(published_dates, default=None)
    return [
        _build_profile(json_path, rates, error_reason, last_published_date)
        for json_path, rates, error_reason in parsed_files
    ]


def _parse_file(json_path: Path) -> tuple[Path, list[CdiDailyRate] | None, str | None]:
    try:
        return json_path, parse_cdi_series(json_path.read_bytes()), None
    except MalformedCdiSeriesError as error:
        # Arquivo fora do contrato aparece no relatório em vez de derrubar o perfil.
        return json_path, None, str(error)


def _build_profile(
    json_path: Path,
    rates: list[CdiDailyRate] | None,
    error_reason: str | None,
    last_published_date: date | None,
) -> CdiFileProfile:
    competence = json_path.parent.name
    source_sha256 = json_path.stem
    if rates is None:
        return CdiFileProfile(competence, source_sha256, unreadable_reason=error_reason)
    rate_dates = {rate.rate_date for rate in rates}
    rate_values = [rate.daily_rate_pct for rate in rates]
    return CdiFileProfile(
        competence=competence,
        source_sha256=source_sha256,
        day_count=len(rates),
        first_date=min(rate_dates, default=None),
        last_date=max(rate_dates, default=None),
        min_rate_pct=min(rate_values, default=None),
        max_rate_pct=max(rate_values, default=None),
        weekend_dates=tuple(sorted(day for day in rate_dates if _is_weekend(day))),
        weekdays_without_rate=_weekdays_without_rate(competence, rate_dates, last_published_date),
    )


def _weekdays_without_rate(
    competence: str, rate_dates: set[date], last_published_date: date | None
) -> tuple[date, ...]:
    if last_published_date is None:
        return ()
    month = YearMonth.parse(competence)
    last_day = min(month.last_day, last_published_date)
    missing_dates = []
    current_day = month.first_day
    while current_day <= last_day:
        if not _is_weekend(current_day) and current_day not in rate_dates:
            missing_dates.append(current_day)
        current_day += ONE_DAY
    return tuple(missing_dates)


def _is_weekend(day: date) -> bool:
    return day.weekday() >= SATURDAY


def iter_cdi_files(landing_directory: Path, source_name: str) -> list[Path]:
    return sorted((landing_directory / source_name).glob("*/*.json"))
