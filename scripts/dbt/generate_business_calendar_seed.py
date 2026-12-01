"""Gera a seed `business_calendar` do dbt a partir das regras de feriados em configs/calendars/.

O dbt não calcula Páscoa nem lê o YAML: o calendário de dias úteis (BR-REC-03) tem uma só
implementação, a de `finflow.contracts.business_calendar`, e a Gold consome o resultado.
Saída determinística (ordem de data, fim de linha LF): rodar de novo não muda o arquivo.
"""

import argparse
import sys
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock, today_in_brazil
from finflow.common.holiday_calendar_config import load_holiday_calendar_config
from finflow.common.logging import RunLogger, get_run_logger
from finflow.contracts.business_calendar import BusinessCalendar, warn_if_coverage_ending

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
HOLIDAY_CONFIG_PATH = REPOSITORY_ROOT / "configs" / "calendars" / "national_holidays.yaml"
DEFAULT_SEED_PATH = REPOSITORY_ROOT / "dbt" / "seeds" / "business_calendar.csv"
SEED_HEADER = "calendar_date,is_weekend,is_holiday"
FIRST_WEEKEND_WEEKDAY = 5
ONE_DAY = timedelta(days=1)
STEP_NAME = "business-calendar-seed"


def render_calendar_seed(calendar: BusinessCalendar) -> str:
    """CSV com um dia por linha, de 1º de janeiro do primeiro ano a 31 de dezembro do último."""
    lines = [SEED_HEADER, *_calendar_lines(calendar)]
    return "\n".join(lines) + "\n"


def _calendar_lines(calendar: BusinessCalendar) -> Iterator[str]:
    day = date(calendar.first_year, 1, 1)
    last_day = date(calendar.last_year, 12, 31)
    while day <= last_day:
        is_weekend = day.weekday() >= FIRST_WEEKEND_WEEKDAY
        is_holiday = day in calendar.holiday_dates
        yield f"{day.isoformat()},{str(is_weekend).lower()},{str(is_holiday).lower()}"
        day += ONE_DAY


def write_calendar_seed(output_path: Path, holiday_config_path: Path = HOLIDAY_CONFIG_PATH) -> int:
    """Grava a seed e devolve quantos dias escreveu."""
    config = load_holiday_calendar_config(holiday_config_path)
    seed_text = render_calendar_seed(BusinessCalendar.from_config(config))
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(seed_text, encoding="utf-8", newline="\n")
    return seed_text.count("\n") - 1


def warn_if_calendar_ending(holiday_config_path: Path, today: date, logger: RunLogger) -> bool:
    """Avisa, em log estruturado, que a cobertura do calendário está perto do fim."""
    config = load_holiday_calendar_config(holiday_config_path)
    return warn_if_coverage_ending(BusinessCalendar.from_config(config), today, logger)


def generate_seed(output_path: Path, run_id: str) -> RunStatus:
    logger = get_run_logger(f"finflow.{STEP_NAME}", run_id)
    day_count = write_calendar_seed(output_path)
    print(f"{day_count} dias gravados em {output_path.name}")  # noqa: T201
    warn_if_calendar_ending(HOLIDAY_CONFIG_PATH, today_in_brazil(SystemClock()), logger)
    return RunStatus.SUCCEEDED


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_SEED_PATH)
    arguments = parser.parse_args()
    return run_cli_step(STEP_NAME, lambda run_id: generate_seed(arguments.output, run_id))


if __name__ == "__main__":
    sys.exit(main())
