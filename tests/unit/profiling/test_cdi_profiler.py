import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from finflow.profiling.__main__ import ReportKind, parse_arguments
from finflow.profiling.cdi_profiler import CdiFileProfile, iter_cdi_files, profile_cdi_files
from finflow.profiling.cdi_report import render_cdi_report

NOVEMBER_SHA256 = "e" * 64
DECEMBER_SHA256 = "f" * 64


def write_series(landing_directory: Path, competence: str, sha256: str, body: str) -> Path:
    json_path = landing_directory / "cdi_daily_rate" / competence / f"{sha256}.json"
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(body, encoding="utf-8")
    return json_path


def sgs_body(rates_by_day: dict[str, str]) -> str:
    return json.dumps([{"data": day, "valor": rate} for day, rate in rates_by_day.items()])


@pytest.fixture
def cdi_landing(tmp_path: Path) -> Path:
    # Novembro/2023 com o feriado de 15/11 (quarta) sem taxa e um sábado publicado por engano.
    november_rates = {
        "13/11/2023": "0.047279",
        "14/11/2023": "0.047279",
        "16/11/2023": "0.047279",
        "17/11/2023": "0.047279",
        "18/11/2023": "0.047279",
    }
    write_series(tmp_path, "2023-11", NOVEMBER_SHA256, sgs_body(november_rates))
    # Dezembro só publicado até o dia 4 (segunda): os dias seguintes não são lacuna.
    december_rates = {"01/12/2023": "0.045513", "04/12/2023": "0.045513"}
    write_series(tmp_path, "2023-12", DECEMBER_SHA256, sgs_body(december_rates))
    return tmp_path


def profile_landing(landing_directory: Path) -> dict[str, CdiFileProfile]:
    profiles = profile_cdi_files(iter_cdi_files(landing_directory, "cdi_daily_rate"))
    return {profile.competence: profile for profile in profiles}


def test_br_num_01_profiles_days_and_decimal_rate_range(cdi_landing: Path) -> None:
    november_profile = profile_landing(cdi_landing)["2023-11"]

    assert november_profile.day_count == 5
    assert november_profile.first_date == date(2023, 11, 13)
    assert november_profile.last_date == date(2023, 11, 18)
    assert november_profile.min_rate_pct == Decimal("0.047279")
    assert november_profile.weekend_dates == (date(2023, 11, 18),)


def test_br_src_06_lists_weekdays_without_rate_up_to_last_published_date(
    cdi_landing: Path,
) -> None:
    profiles = profile_landing(cdi_landing)

    november_missing = profiles["2023-11"].weekdays_without_rate
    assert date(2023, 11, 15) in november_missing
    assert date(2023, 11, 1) in november_missing
    assert date(2023, 11, 30) in november_missing
    assert profiles["2023-12"].weekdays_without_rate == ()


def test_br_num_02_malformed_file_is_reported_without_stopping_the_others(tmp_path: Path) -> None:
    write_series(tmp_path, "2023-12", DECEMBER_SHA256, sgs_body({"01/12/2023": "0.045513"}))
    write_series(tmp_path, "2024-01", NOVEMBER_SHA256, '{"erro": "fora do ar"}')

    profiles = profile_landing(tmp_path)
    report = render_cdi_report(profiles.values(), date(2026, 11, 29))

    assert profiles["2023-12"].day_count == 1
    assert "malformada" in profiles["2024-01"].unreadable_reason
    assert "| 2024-01 | `eeeeeeeeeeee` | ILEGÍVEL:" in report
    assert "- Arquivos: 2 (1 ilegíveis)" in report


def test_report_shows_rate_range_with_daily_factor_and_gaps(cdi_landing: Path) -> None:
    report = render_cdi_report(profile_landing(cdi_landing).values(), date(2026, 11, 29))

    assert "- Taxa máxima: 0.04727900 % a.d. (fator 1.0004727900000000)" in report
    assert "- Última data publicada: 2023-12-04" in report
    assert "| 2023-12 | `ffffffffffff` | 2 | 2023-12-01 | 2023-12-04 |" in report
    assert "2023-11-15" in report


@pytest.mark.parametrize(
    ("arguments", "expected_report", "expected_output"),
    [
        ([], ReportKind.FUND_DAILY, "fund_daily_report.md"),
        (["--report", "registry"], ReportKind.REGISTRY, "registry_report.md"),
        (["--report", "cdi", "--output", "saida.md"], ReportKind.CDI, "saida.md"),
    ],
)
def test_cli_picks_report_and_default_output(
    arguments: list[str], expected_report: ReportKind, expected_output: str
) -> None:
    parsed_arguments = parse_arguments(arguments)

    assert parsed_arguments.report is expected_report
    assert parsed_arguments.output.name == expected_output


def test_cli_rejects_unknown_report() -> None:
    with pytest.raises(SystemExit):
        parse_arguments(["--report", "balanco"])
