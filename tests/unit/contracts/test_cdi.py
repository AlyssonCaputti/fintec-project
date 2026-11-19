import json
from datetime import date
from decimal import Decimal

import pytest

from finflow.common.errors import MalformedCdiSeriesError
from finflow.contracts.cdi import CdiDailyRate, daily_factor_from_rate, parse_cdi_series

# Trecho no formato exato devolvido pelo SGS (dezembro de 2023).
SGS_RESPONSE = '[{"data":"01/12/2023","valor":"0.045513"},{"data":"04/12/2023","valor":"0.045513"}]'


def test_br_num_01_parses_rates_as_decimal_with_daily_factor() -> None:
    first_rate, second_rate = parse_cdi_series(SGS_RESPONSE)

    assert first_rate == CdiDailyRate(
        rate_date=date(2023, 12, 1),
        daily_rate_pct=Decimal("0.045513"),
        daily_factor=Decimal("1.00045513"),
    )
    assert second_rate.rate_date == date(2023, 12, 4)
    assert isinstance(first_rate.daily_rate_pct, Decimal)


def test_br_num_01_daily_factor_has_fixed_scale_of_sixteen_places() -> None:
    factor = daily_factor_from_rate(Decimal("0.05078800"))

    assert str(factor) == "1.0005078800000000"
    assert factor.as_tuple().exponent == -16


def test_br_num_01_rate_keeps_contract_scale_of_eight_places() -> None:
    (rate,) = parse_cdi_series(b'[{"data":"02/01/2026","valor":"0.050788"}]')

    assert str(rate.daily_rate_pct) == "0.05078800"


def test_accepts_empty_series_for_period_without_business_days() -> None:
    assert parse_cdi_series("[]") == []


@pytest.mark.parametrize(
    ("entry", "expected_reason"),
    [
        ({"data": "2023-12-01", "valor": "0.045513"}, "dd/mm/aaaa"),
        ({"data": "31/02/2023", "valor": "0.045513"}, "inexistente"),
        ({"data": "01/12/2023", "valor": 0.045513}, "texto"),
        ({"data": "01/12/2023", "valor": "abc"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "NaN"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "0.123456789"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "0.0507880000"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "10000"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "5E-2"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "-0.04"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "+0.04"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "0.0_4"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": " 0.04"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": ".04"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023", "valor": "٠.04"}, "DECIMAL(12,8)"),
        ({"data": "01/12/2023"}, "'data' e 'valor'"),
        ({"data": "01/12/2023", "valor": "0.04", "extra": "1"}, "'data' e 'valor'"),
        ("01/12/2023;0.045513", "'data' e 'valor'"),
    ],
)
def test_br_num_02_malformed_entry_is_rejected_with_position_and_reason(
    entry: object, expected_reason: str
) -> None:
    valid_entry = {"data": "30/11/2023", "valor": "0.045513"}

    with pytest.raises(MalformedCdiSeriesError) as raised:
        parse_cdi_series(json.dumps([valid_entry, entry]))

    assert raised.value.entry_position == 1
    assert expected_reason in str(raised.value)


@pytest.mark.parametrize(
    "raw_response",
    [
        '{"erro": "intervalo maior que 10 anos"}',
        "<html>Serviço indisponível</html>",
        "",
    ],
)
def test_br_num_02_response_that_is_not_a_series_is_rejected(raw_response: str) -> None:
    with pytest.raises(MalformedCdiSeriesError):
        parse_cdi_series(raw_response)


def test_br_key_04_repeated_date_in_the_same_response_is_rejected() -> None:
    repeated_response = json.dumps(
        [{"data": "01/12/2023", "valor": "0.04"}, {"data": "01/12/2023", "valor": "0.05"}]
    )

    with pytest.raises(MalformedCdiSeriesError, match="2023-12-01"):
        parse_cdi_series(repeated_response)
