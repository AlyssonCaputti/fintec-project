from datetime import date
from pathlib import Path

import pytest
import yaml

from finflow.common.errors import ConfigurationError
from finflow.common.holiday_calendar_config import (
    DEFAULT_COVERAGE_WARNING_MONTHS,
    EasterRelativeHolidayRule,
    FixedHolidayRule,
    OneOffHoliday,
    load_holiday_calendar_config,
)

REPOSITORY_CONFIG_DIRECTORY = Path(__file__).resolve().parents[3] / "configs"

VALID_CALENDAR = """
coverage:
  first_year: 2020
  last_year: 2021
fixed_holidays:
  - name: Natal
    month: 12
    day: 25
    source: lei
  - name: Consciência Negra
    month: 11
    day: 20
    first_year: 2024
    source: lei
easter_relative_holidays:
  - name: Paixão de Cristo
    days_from_easter: -2
    source: ANBIMA
one_off_holidays:
  - name: Feriado avulso
    date: 2021-03-15
    source: decreto
"""


def write_calendar(directory: Path, content: str) -> Path:
    calendar_path = directory / "national_holidays.yaml"
    calendar_path.write_text(content, encoding="utf-8")
    return calendar_path


def test_loads_every_kind_of_holiday_rule(tmp_path: Path) -> None:
    config = load_holiday_calendar_config(write_calendar(tmp_path, VALID_CALENDAR))

    assert (config.first_year, config.last_year) == (2020, 2021)
    assert config.fixed_holidays[0] == FixedHolidayRule(name="Natal", month=12, day=25)
    assert config.fixed_holidays[1].first_year == 2024
    assert config.easter_relative_holidays == (
        EasterRelativeHolidayRule(name="Paixão de Cristo", days_from_easter=-2),
    )
    assert config.one_off_holidays == (
        OneOffHoliday(name="Feriado avulso", holiday_date=date(2021, 3, 15)),
    )


def test_default_path_follows_config_directory_variable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "calendars").mkdir()
    write_calendar(tmp_path / "calendars", VALID_CALENDAR)
    monkeypatch.setenv("FINFLOW_CONFIG_DIR", str(tmp_path))

    assert load_holiday_calendar_config().first_year == 2020


def test_fixed_rule_only_applies_inside_its_years() -> None:
    black_consciousness_day = FixedHolidayRule(
        name="Consciência Negra", month=11, day=20, first_year=2024
    )

    assert not black_consciousness_day.applies_to(2023)
    assert black_consciousness_day.applies_to(2024)


def test_missing_calendar_file_is_configuration_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="não encontrado"):
        load_holiday_calendar_config(tmp_path / "absent.yaml")


@pytest.mark.parametrize(
    ("original_text", "broken_text"),
    [
        ("    month: 12\n    day: 25\n", "    month: 2\n    day: 30\n"),
        ("    date: 2021-03-15\n", "    date: 15/03/2021\n"),
        ("  first_year: 2020\n", ""),
        ("  first_year: 2020\n", "  first_year: 2030\n"),
        ("    first_year: 2024\n", "    first_year: 2024\n    last_year: 2010\n"),
        ("    date: 2021-03-15\n", "    date: 2025-03-15\n"),
    ],
    ids=[
        "impossible-day",
        "one-off-date-not-iso",
        "missing-coverage-year",
        "inverted-coverage",
        "inverted-rule-validity",
        "one-off-outside-coverage",
    ],
)
def test_invalid_calendar_is_configuration_error(
    tmp_path: Path, original_text: str, broken_text: str
) -> None:
    broken_calendar = VALID_CALENDAR.replace(original_text, broken_text, 1)
    assert broken_calendar != VALID_CALENDAR

    with pytest.raises(ConfigurationError, match="inválido"):
        load_holiday_calendar_config(write_calendar(tmp_path, broken_calendar))


def test_repository_calendar_documents_a_source_for_every_rule() -> None:
    calendar_path = REPOSITORY_CONFIG_DIRECTORY / "calendars" / "national_holidays.yaml"
    raw_calendar = yaml.safe_load(calendar_path.read_text(encoding="utf-8"))
    every_rule = (
        raw_calendar["fixed_holidays"]
        + raw_calendar["easter_relative_holidays"]
        + (raw_calendar["one_off_holidays"] or [])
    )

    assert all(rule.get("source") for rule in every_rule)
    assert load_holiday_calendar_config(calendar_path).first_year == 2000


def test_warning_months_defaults_to_six_when_omitted(tmp_path: Path) -> None:
    config = load_holiday_calendar_config(write_calendar(tmp_path, VALID_CALENDAR))

    assert config.warning_months == DEFAULT_COVERAGE_WARNING_MONTHS == 6


def test_warning_months_is_read_from_the_coverage_section(tmp_path: Path) -> None:
    calendar_with_threshold = VALID_CALENDAR.replace(
        "  last_year: 2021\n", "  last_year: 2021\n  warning_months: 9\n", 1
    )

    config = load_holiday_calendar_config(write_calendar(tmp_path, calendar_with_threshold))

    assert config.warning_months == 9


@pytest.mark.parametrize("invalid_months", ["0", "-3", "abc"])
def test_invalid_warning_months_is_configuration_error(tmp_path: Path, invalid_months: str) -> None:
    broken_calendar = VALID_CALENDAR.replace(
        "  last_year: 2021\n", f"  last_year: 2021\n  warning_months: {invalid_months}\n", 1
    )

    with pytest.raises(ConfigurationError, match="inválido"):
        load_holiday_calendar_config(write_calendar(tmp_path, broken_calendar))
