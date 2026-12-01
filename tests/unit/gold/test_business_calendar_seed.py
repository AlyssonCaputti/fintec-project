import csv
import importlib.util
import logging
from datetime import date
from pathlib import Path
from types import ModuleType

import pytest

from finflow.common.logging import get_run_logger

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
SCRIPT_PATH = REPOSITORY_ROOT / "scripts" / "dbt" / "generate_business_calendar_seed.py"


def load_seed_script() -> ModuleType:
    specification = importlib.util.spec_from_file_location("seed_script", SCRIPT_PATH)
    assert specification is not None and specification.loader is not None
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def seed_script() -> ModuleType:
    return load_seed_script()


@pytest.fixture(scope="module")
def regenerated_seed(seed_script: ModuleType, tmp_path_factory: pytest.TempPathFactory) -> Path:
    output_path = tmp_path_factory.mktemp("seed") / "business_calendar.csv"
    seed_script.write_calendar_seed(output_path)
    return output_path


def read_seed_by_date(seed_path: Path) -> dict[date, dict[str, str]]:
    with seed_path.open(encoding="utf-8", newline="") as seed_file:
        return {date.fromisoformat(row["calendar_date"]): row for row in csv.DictReader(seed_file)}


def test_committed_seed_matches_the_holiday_config_br_rec_03(
    seed_script: ModuleType, regenerated_seed: Path
) -> None:
    committed_bytes = seed_script.DEFAULT_SEED_PATH.read_bytes()

    assert committed_bytes == regenerated_seed.read_bytes()


def test_seed_covers_every_day_of_the_configured_years(regenerated_seed: Path) -> None:
    seed_by_date = read_seed_by_date(regenerated_seed)

    assert min(seed_by_date) == date(2000, 1, 1)
    assert max(seed_by_date) == date(2027, 12, 31)
    assert len(seed_by_date) == (date(2027, 12, 31) - date(2000, 1, 1)).days + 1


def test_seed_uses_unix_line_endings_to_stay_identical_across_systems(
    regenerated_seed: Path,
) -> None:
    assert b"\r" not in regenerated_seed.read_bytes()


@pytest.mark.parametrize(
    ("day", "is_weekend", "is_holiday"),
    [
        (date(2026, 6, 4), False, True),  # Corpus Christi, feriado móvel
        (date(2026, 12, 24), False, False),  # dia útil para a ANBIMA
        (date(2026, 10, 10), True, False),  # sábado
        (date(2026, 9, 7), False, True),  # Independência
        (date(2023, 11, 20), False, False),  # Consciência Negra só é feriado nacional desde 2024
        (date(2024, 11, 20), False, True),
    ],
)
def test_seed_flags_weekends_and_holidays_br_rec_03(
    regenerated_seed: Path, day: date, is_weekend: bool, is_holiday: bool
) -> None:
    row = read_seed_by_date(regenerated_seed)[day]

    assert (row["is_weekend"], row["is_holiday"]) == (
        str(is_weekend).lower(),
        str(is_holiday).lower(),
    )


def test_script_warns_when_the_repository_calendar_is_close_to_its_end(
    seed_script: ModuleType, caplog: pytest.LogCaptureFixture
) -> None:
    logger = get_run_logger("test.seed", "run-1")

    with caplog.at_level(logging.WARNING):
        warned = seed_script.warn_if_calendar_ending(
            seed_script.HOLIDAY_CONFIG_PATH, date(2027, 8, 1), logger
        )

    assert warned is True
    assert caplog.records[0].context["event"] == "calendar_coverage_ending"


def test_script_stays_quiet_while_the_repository_calendar_has_margin(
    seed_script: ModuleType, caplog: pytest.LogCaptureFixture
) -> None:
    logger = get_run_logger("test.seed", "run-1")

    with caplog.at_level(logging.WARNING):
        warned = seed_script.warn_if_calendar_ending(
            seed_script.HOLIDAY_CONFIG_PATH, date(2026, 11, 30), logger
        )

    assert warned is False
    assert caplog.records == []
