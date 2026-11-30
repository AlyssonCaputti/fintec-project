"""Gestor do cadastro na Silver: CPF vira HMAC e nome de pessoa física não segue (BR-LGPD)."""

import hmac
import re

import pytest

from finflow.common.errors import InvalidManagerDocumentError, MissingPiiKeyError
from finflow.silver.registry.manager import (
    ManagerReference,
    load_pii_key,
    resolve_manager,
)

PII_KEY = b"k" * 32
OTHER_PII_KEY = b"z" * 32
CPF = "529.982.247-25"
CNPJ = "11.222.333/0001-81"


def test_br_lgpd_01_personal_document_becomes_hmac_and_never_stays_in_clear() -> None:
    manager = resolve_manager("PF", CPF, "Fulano de Tal", PII_KEY)

    assert manager is not None
    assert manager.manager_person_type == "PF"
    assert re.fullmatch(r"[0-9a-f]{64}", manager.manager_key)
    assert "52998224725" not in manager.manager_key
    expected = hmac.new(PII_KEY, b"52998224725", "sha256").hexdigest()
    assert manager.manager_key == expected


def test_br_lgpd_01_same_person_gets_the_same_key_with_or_without_mask() -> None:
    masked = resolve_manager("PF", CPF, "Fulano", PII_KEY)
    plain = resolve_manager("PF", "52998224725", "Fulano", PII_KEY)

    assert masked == plain


def test_br_lgpd_01_key_depends_on_the_secret() -> None:
    first = resolve_manager("PF", CPF, "Fulano", PII_KEY)
    second = resolve_manager("PF", CPF, "Fulano", OTHER_PII_KEY)

    assert first is not None and second is not None
    assert first.manager_key != second.manager_key


def test_br_lgpd_01_cpf_with_lost_leading_zeros_is_completed_before_hashing() -> None:
    lost_zeros = resolve_manager("PF", "1234567890", "Fulano", PII_KEY)
    complete = resolve_manager("PF", "01234567890", "Fulano", PII_KEY)

    assert lost_zeros == complete


def test_br_lgpd_02_name_of_personal_manager_does_not_reach_the_silver() -> None:
    manager = resolve_manager("PF", CPF, "Fulano de Tal", PII_KEY)

    assert manager is not None
    assert manager.manager_name is None
    assert "Fulano" not in repr(manager)


def test_company_manager_keeps_normalized_cnpj_and_name() -> None:
    manager = resolve_manager("PJ", CNPJ, "Gestora de Recursos S.A.", PII_KEY)

    assert manager == ManagerReference(
        manager_key="11222333000181",
        manager_name="Gestora de Recursos S.A.",
        manager_person_type="PJ",
    )


def test_manager_without_document_is_absent() -> None:
    assert resolve_manager("", "", "", PII_KEY) is None
    assert resolve_manager("PJ", "  ", "Gestora", PII_KEY) is None


@pytest.mark.parametrize(
    ("person_type", "document"),
    [("XX", CNPJ), ("PF", "123"), ("PF", "529.982.247-2A"), ("PJ", "123")],
)
def test_invalid_manager_document_is_refused_without_echoing_the_value(
    person_type: str, document: str
) -> None:
    with pytest.raises(InvalidManagerDocumentError) as raised:
        resolve_manager(person_type, document, "Nome", PII_KEY)

    assert document not in str(raised.value)


def test_pii_key_is_read_from_the_environment() -> None:
    assert load_pii_key({"FINFLOW_PII_KEY": "s" * 32}) == b"s" * 32


@pytest.mark.parametrize("environment", [{}, {"FINFLOW_PII_KEY": ""}, {"FINFLOW_PII_KEY": "curta"}])
def test_missing_or_short_pii_key_stops_the_registry_build(environment: dict[str, str]) -> None:
    with pytest.raises(MissingPiiKeyError):
        load_pii_key(environment)
