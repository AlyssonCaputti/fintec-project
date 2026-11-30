"""Validação item a item da série do CDI na Silver: só a linha inválida vai para a quarentena."""

import json
from datetime import date
from decimal import Decimal

import pytest

from finflow.common.errors import MalformedCdiSeriesError
from finflow.silver.cdi.validation import validate_cdi_entries

VALID_ENTRY = {"data": "01/12/2023", "valor": "0.045513"}


def _series(*entries: object) -> str:
    return json.dumps(list(entries))


def test_br_val_05_keeps_valid_days_when_one_rate_overflows_the_precision() -> None:
    overflowing_rate = {"data": "04/12/2023", "valor": "123456789.5"}
    last_entry = {"data": "05/12/2023", "valor": "0.045513"}

    outcome = validate_cdi_entries(_series(VALID_ENTRY, overflowing_rate, last_entry))

    assert [rate.rate_date for rate in outcome.accepted] == [date(2023, 12, 1), date(2023, 12, 5)]
    (rejection,) = outcome.rejected
    assert (rejection.rejection_code, rejection.rule_id) == ("NUMERIC_OVERFLOW", "BR-VAL-05")
    assert rejection.position == 1
    assert "123456789.5" in rejection.raw_entry


@pytest.mark.parametrize("rate_text", ["0.123456789", "10000", "99999.00000001"])
def test_br_num_02_rate_beyond_the_precision_is_never_rounded_on_entry(rate_text: str) -> None:
    outcome = validate_cdi_entries(_series({"data": "04/12/2023", "valor": rate_text}))

    assert outcome.accepted == []
    assert outcome.rejected[0].rejection_code == "NUMERIC_OVERFLOW"


@pytest.mark.parametrize("rate_text", ["abc", "NaN", "5E-2", "-0.04", "+0.04", ".04", " 0.04", ""])
def test_br_val_05_text_that_is_not_a_plain_decimal_is_an_invalid_number(rate_text: str) -> None:
    outcome = validate_cdi_entries(_series({"data": "04/12/2023", "valor": rate_text}))

    assert outcome.rejected[0].rejection_code == "INVALID_NUMBER"
    assert outcome.rejected[0].rule_id == "BR-VAL-05"


def test_br_val_05_rate_that_is_not_text_is_an_invalid_number() -> None:
    outcome = validate_cdi_entries(_series({"data": "04/12/2023", "valor": 0.045513}))

    assert outcome.rejected[0].rejection_code == "INVALID_NUMBER"


@pytest.mark.parametrize("date_text", ["2023-12-04", "31/02/2023", "", None])
def test_br_val_04_unparseable_date_goes_to_quarantine(date_text: str | None) -> None:
    outcome = validate_cdi_entries(_series({"data": date_text, "valor": "0.045513"}))

    assert outcome.rejected[0].rejection_code == "INVALID_DATE"
    assert outcome.rejected[0].rule_id == "BR-VAL-04"


@pytest.mark.parametrize("entry", [{"data": "04/12/2023"}, "04/12/2023;0.04", None])
def test_br_val_01_item_without_date_and_rate_is_malformed(entry: object) -> None:
    outcome = validate_cdi_entries(_series(entry, VALID_ENTRY))

    assert [rate.rate_date for rate in outcome.accepted] == [date(2023, 12, 1)]
    assert outcome.rejected[0].rejection_code == "MALFORMED_LINE"
    assert outcome.rejected[0].rule_id == "BR-VAL-01"


def test_br_val_10_repeated_date_keeps_the_first_item_and_quarantines_the_others() -> None:
    repeated_entry = {"data": "01/12/2023", "valor": "0.050000"}

    outcome = validate_cdi_entries(_series(VALID_ENTRY, repeated_entry))

    (accepted,) = outcome.accepted
    assert accepted.daily_rate_pct == Decimal("0.04551300")
    (rejection,) = outcome.rejected
    assert (rejection.rejection_code, rejection.position) == ("DUPLICATE_IN_FILE", 1)


def test_balance_every_item_is_accepted_or_rejected_exactly_once() -> None:
    entries = [
        VALID_ENTRY,
        {"data": "02/12/2023", "valor": "abc"},
        {"data": "03/12/2023", "valor": "99999"},
        {"data": "bad", "valor": "0.04"},
        {"data": "05/12/2023", "valor": "0.045513"},
    ]

    outcome = validate_cdi_entries(_series(*entries))

    assert len(outcome.accepted) + len(outcome.rejected) == len(entries)
    assert sorted(rejection.position for rejection in outcome.rejected) == [1, 2, 3]


def test_empty_series_has_nothing_to_accept_or_reject() -> None:
    outcome = validate_cdi_entries("[]")

    assert outcome.accepted == [] and outcome.rejected == []


@pytest.mark.parametrize("raw_response", ['{"erro": "intervalo inválido"}', "<html></html>", ""])
def test_response_that_is_not_a_series_still_fails_the_whole_file(raw_response: str) -> None:
    with pytest.raises(MalformedCdiSeriesError):
        validate_cdi_entries(raw_response)
