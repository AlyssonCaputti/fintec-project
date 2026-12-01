"""Vigente do CDI numa competência: a versão que chegou por último vence (BR-CDC-03)."""

import json
from datetime import date
from decimal import Decimal

from finflow.silver.cdi.validation import validate_cdi_items
from finflow.silver.cdi.versions import (
    CdiVersionItems,
    keep_dates_inside_competence,
    select_current_rates,
)


def _version(sha256: str, *entries: dict[str, str]) -> CdiVersionItems:
    items = list(entries)
    return CdiVersionItems(
        source_file_sha256=sha256,
        csv_member="sgs_12.json",
        line_numbers=list(range(2, 2 + len(items))),
        validation=validate_cdi_items(items),
    )


def _entry(day: str, rate: str) -> dict[str, str]:
    return {"data": f"{day}/12/2023", "valor": rate}


def test_br_cdc_03_later_version_replaces_only_the_rate_that_changed() -> None:
    first = _version("sha-1", _entry("01", "0.045513"), _entry("04", "0.045513"))
    second = _version("sha-2", _entry("01", "0.045513"), _entry("04", "0.046000"))

    current = {item.rate.rate_date: item for item in select_current_rates([first, second])}

    assert current[date(2023, 12, 4)].rate.daily_rate_pct == Decimal("0.04600000")
    assert current[date(2023, 12, 4)].source_file_sha256 == "sha-2"
    assert current[date(2023, 12, 1)].source_file_sha256 == "sha-1"


def test_day_present_only_in_an_older_version_is_kept() -> None:
    first = _version("sha-1", _entry("01", "0.045513"), _entry("04", "0.045513"))
    second = _version("sha-2", _entry("04", "0.046000"))

    current = {item.rate.rate_date: item for item in select_current_rates([first, second])}

    assert set(current) == {date(2023, 12, 1), date(2023, 12, 4)}
    assert current[date(2023, 12, 1)].source_file_sha256 == "sha-1"


def test_line_number_follows_the_item_that_won() -> None:
    first = _version("sha-1", _entry("01", "0.04"), _entry("04", "0.05"))

    current = {item.rate.rate_date: item for item in select_current_rates([first])}

    assert current[date(2023, 12, 4)].line_number == 3


def test_item_rejected_in_the_latest_version_does_not_erase_the_older_valid_rate() -> None:
    first = _version("sha-1", _entry("04", "0.045513"))
    second = _version("sha-2", _entry("04", "99999999"))

    (current,) = select_current_rates([first, second])

    assert current.source_file_sha256 == "sha-1"
    assert second.validation.rejected[0].rejection_code == "NUMERIC_OVERFLOW"


def test_br_val_04_date_outside_the_competence_month_goes_to_quarantine() -> None:
    version = _version("sha-1", _entry("04", "0.045513"), {"data": "02/01/2024", "valor": "0.04"})

    inside_only = keep_dates_inside_competence(version, "2023-12")

    assert [rate.rate_date for rate in inside_only.validation.accepted] == [date(2023, 12, 4)]
    (rejection,) = inside_only.validation.rejected
    assert (rejection.rejection_code, rejection.rule_id) == ("INVALID_DATE", "BR-VAL-04")
    assert rejection.position == 1
    assert json.loads(rejection.raw_entry)["data"] == "02/01/2024"
