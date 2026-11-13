import pytest

from finflow.extract.__main__ import parse_arguments
from finflow.extract.competence import YearMonth
from finflow.extract.sources import ExtractionMode


def test_parses_backfill_range() -> None:
    parsed_arguments = parse_arguments(
        ["--mode", "backfill", "--start", "2021-01", "--end", "2021-03"]
    )

    assert parsed_arguments.mode is ExtractionMode.BACKFILL
    assert parsed_arguments.start == YearMonth(2021, 1)
    assert parsed_arguments.end == YearMonth(2021, 3)


def test_rejects_unknown_mode() -> None:
    with pytest.raises(SystemExit):
        parse_arguments(["--mode", "hourly"])


@pytest.mark.parametrize(
    "invalid_arguments",
    [
        ["--mode", "daily", "--start", "2021-01"],
        ["--mode", "backfill", "--start", "2021-01"],
        ["--mode", "backfill", "--start", "2021-03", "--end", "2021-01"],
    ],
)
def test_rejects_inconsistent_competence_range(invalid_arguments: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_arguments(invalid_arguments)


def test_rejects_malformed_competence() -> None:
    with pytest.raises(SystemExit):
        parse_arguments(["--mode", "backfill", "--start", "2021/01", "--end", "2021-03"])
