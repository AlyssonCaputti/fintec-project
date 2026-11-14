import pytest

from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj


@pytest.mark.parametrize(
    ("raw_cnpj", "expected"),
    [
        ("00.017.024/0001-53", "00017024000153"),
        ("00332266000131", "00332266000131"),
        ("332266000131", "00332266000131"),
        (" 12.abc.345/01de-35 ", "12ABC34501DE35"),
    ],
)
def test_br_key_01_normalization(raw_cnpj: str, expected: str) -> None:
    assert normalize_cnpj(raw_cnpj) == expected


@pytest.mark.parametrize(
    "valid_cnpj",
    [
        "00017024000153",  # fundo real do informe diário
        "00332266000131",  # classe real do cadastro RCVM 175
        "12ABC34501DE35",  # exemplo oficial de CNPJ alfanumérico
    ],
)
def test_br_key_02_accepts_valid_check_digits(valid_cnpj: str) -> None:
    assert has_valid_check_digits(valid_cnpj)


@pytest.mark.parametrize(
    "invalid_cnpj",
    [
        "00017024000154",  # dígito verificador trocado
        "11111111111111",  # sequência repetida
        "0001702400015",  # curto demais
        "12ABC34501DE3X",  # verificador não numérico
        "",
    ],
)
def test_br_key_02_rejects_invalid_cnpj(invalid_cnpj: str) -> None:
    assert not has_valid_check_digits(invalid_cnpj)
