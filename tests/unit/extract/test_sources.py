from datetime import date

import pytest

from finflow.extract.competence import YearMonth
from finflow.extract.sources import (
    ExtractionMode,
    SourceName,
    cdi_rate_file,
    fund_daily_report_file,
    plan_extraction,
)

TODAY = date(2026, 11, 29)


def planned_keys(mode: ExtractionMode, **backfill_range: YearMonth) -> list[tuple[str, str]]:
    planned_files = plan_extraction(mode, TODAY, **backfill_range)
    return [(planned_file.source.value, planned_file.competence) for planned_file in planned_files]


def test_monthly_report_url_follows_cvm_naming() -> None:
    source_file = fund_daily_report_file(YearMonth(2026, 10))

    assert source_file.url == (
        "https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202610.zip"
    )


def test_monthly_report_before_2021_is_rejected() -> None:
    with pytest.raises(ValueError, match="histórico"):
        fund_daily_report_file(YearMonth(2020, 12))


def test_br_src_06_cdi_request_covers_exactly_one_month() -> None:
    source_file = cdi_rate_file(YearMonth(2024, 2))

    assert "dataInicial=01/02/2024" in source_file.url
    assert "dataFinal=29/02/2024" in source_file.url
    assert "bcdata.sgs.12" in source_file.url


def test_br_src_05_daily_window_is_current_and_previous_month() -> None:
    keys = planned_keys(ExtractionMode.DAILY)

    assert ("fund_daily_report", "2026-11") in keys
    assert ("fund_daily_report", "2026-10") in keys
    assert ("fund_daily_report", "2026-09") not in keys
    assert ("fund_registry", "snapshot") in keys
    assert ("legacy_fund_registry", "snapshot") in keys
    assert ("cdi_daily_rate", "2026-10") in keys


def test_br_src_05_weekly_window_is_m2_to_m11() -> None:
    keys = planned_keys(ExtractionMode.WEEKLY)

    competences = [competence for source, competence in keys if source == "fund_daily_report"]
    assert competences[0] == "2026-09"
    assert competences[-1] == "2025-12"
    assert len(competences) == 10
    assert ("legacy_fund_registry_history", "snapshot") in keys


def test_backfill_uses_yearly_history_before_2021_and_monthly_after() -> None:
    keys = planned_keys(
        ExtractionMode.BACKFILL,
        backfill_start=YearMonth(2020, 11),
        backfill_end=YearMonth(2021, 1),
    )

    assert ("fund_daily_report_history", "2020") in keys
    assert ("fund_daily_report", "2021-01") in keys
    assert ("legacy_fund_registry_history", "snapshot") in keys
    assert keys.count(("fund_daily_report_history", "2020")) == 1
    assert sum(1 for source, _ in keys if source == SourceName.CDI_DAILY_RATE) == 3


def test_backfill_never_plans_future_months() -> None:
    keys = planned_keys(
        ExtractionMode.BACKFILL,
        backfill_start=YearMonth(2026, 10),
        backfill_end=YearMonth(2027, 3),
    )

    competences = {competence for _, competence in keys}
    assert "2026-12" not in competences
    assert "2026-11" in competences


def test_backfill_entirely_in_the_future_plans_nothing() -> None:
    keys = planned_keys(
        ExtractionMode.BACKFILL,
        backfill_start=YearMonth(2027, 1),
        backfill_end=YearMonth(2027, 3),
    )

    assert keys == []


def test_backfill_requires_explicit_range() -> None:
    with pytest.raises(ValueError, match="backfill"):
        plan_extraction(ExtractionMode.BACKFILL, TODAY)
