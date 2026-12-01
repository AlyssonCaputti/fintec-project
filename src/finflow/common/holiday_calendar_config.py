"""Regras de feriados lidas de configs/calendars/, base do calendário de dias úteis."""

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from finflow.common.config import resolve_config_directory
from finflow.common.errors import ConfigurationError

HOLIDAY_CALENDAR_RELATIVE_PATH = Path("calendars") / "national_holidays.yaml"
# Valido dia e mês num ano bissexto para aceitar 29/02 e recusar 31/04.
LEAP_YEAR_FOR_VALIDATION = 2000
# Meses de antecedência do aviso de que a cobertura do calendário está acabando.
DEFAULT_COVERAGE_WARNING_MONTHS = 6


@dataclass(frozen=True)
class FixedHolidayRule:
    name: str
    month: int
    day: int
    first_year: int | None = None
    last_year: int | None = None

    def applies_to(self, year: int) -> bool:
        starts_before = self.first_year is None or self.first_year <= year
        ends_after = self.last_year is None or year <= self.last_year
        return starts_before and ends_after


@dataclass(frozen=True)
class EasterRelativeHolidayRule:
    name: str
    days_from_easter: int


@dataclass(frozen=True)
class OneOffHoliday:
    name: str
    holiday_date: date


@dataclass(frozen=True)
class HolidayCalendarConfig:
    first_year: int
    last_year: int
    fixed_holidays: tuple[FixedHolidayRule, ...]
    easter_relative_holidays: tuple[EasterRelativeHolidayRule, ...]
    one_off_holidays: tuple[OneOffHoliday, ...]
    warning_months: int = DEFAULT_COVERAGE_WARNING_MONTHS


def load_holiday_calendar_config(config_path: Path | None = None) -> HolidayCalendarConfig:
    """Lê as regras de feriados; sem caminho, usa o arquivo padrão do diretório de configs."""
    selected_path = config_path or resolve_config_directory() / HOLIDAY_CALENDAR_RELATIVE_PATH
    if not selected_path.is_file():
        raise ConfigurationError(f"calendário de feriados não encontrado: {selected_path}")
    raw_config = yaml.safe_load(selected_path.read_text(encoding="utf-8")) or {}
    try:
        return _build_holiday_calendar_config(raw_config)
    except (KeyError, TypeError, ValueError) as error:
        raise ConfigurationError(
            f"calendário de feriados inválido em {selected_path}: {error}"
        ) from error


def _build_holiday_calendar_config(raw_config: dict[str, Any]) -> HolidayCalendarConfig:
    coverage = raw_config["coverage"]
    config = HolidayCalendarConfig(
        first_year=int(coverage["first_year"]),
        last_year=int(coverage["last_year"]),
        fixed_holidays=tuple(
            _build_fixed_rule(raw_rule) for raw_rule in raw_config["fixed_holidays"]
        ),
        easter_relative_holidays=tuple(
            EasterRelativeHolidayRule(
                name=raw_rule["name"], days_from_easter=int(raw_rule["days_from_easter"])
            )
            for raw_rule in raw_config["easter_relative_holidays"]
        ),
        one_off_holidays=tuple(
            # O YAML já converte AAAA-MM-DD em date; texto em outro formato vira erro aqui.
            OneOffHoliday(name=raw_holiday["name"], holiday_date=_as_date(raw_holiday["date"]))
            for raw_holiday in raw_config["one_off_holidays"] or ()
        ),
        warning_months=int(coverage.get("warning_months", DEFAULT_COVERAGE_WARNING_MONTHS)),
    )
    _ensure_consistent(config)
    return config


def _ensure_consistent(config: HolidayCalendarConfig) -> None:
    # Erro de configuração tem de aparecer no carregamento, não ao consultar uma data.
    if config.first_year > config.last_year:
        raise ValueError(f"cobertura invertida: {config.first_year} > {config.last_year}")
    if config.warning_months < 1:
        raise ValueError(f"warning_months deve ser positivo: {config.warning_months}")
    for rule in config.fixed_holidays:
        if rule.first_year and rule.last_year and rule.first_year > rule.last_year:
            raise ValueError(f"vigência invertida no feriado {rule.name!r}")
    for holiday in config.one_off_holidays:
        if not config.first_year <= holiday.holiday_date.year <= config.last_year:
            raise ValueError(f"feriado avulso {holiday.name!r} fora da cobertura")


def _build_fixed_rule(raw_rule: dict[str, Any]) -> FixedHolidayRule:
    rule = FixedHolidayRule(
        name=raw_rule["name"],
        month=int(raw_rule["month"]),
        day=int(raw_rule["day"]),
        first_year=_optional_year(raw_rule.get("first_year")),
        last_year=_optional_year(raw_rule.get("last_year")),
    )
    date(LEAP_YEAR_FOR_VALIDATION, rule.month, rule.day)
    return rule


def _optional_year(raw_value: object) -> int | None:
    return None if raw_value is None else int(raw_value)


def _as_date(raw_value: object) -> date:
    if isinstance(raw_value, datetime) or not isinstance(raw_value, date):
        raise ValueError(f"data de feriado avulso deve ser AAAA-MM-DD: {raw_value!r}")
    return raw_value
