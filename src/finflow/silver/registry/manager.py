"""Gestor do cadastro: CPF de PF vira HMAC e o nome da PF não segue (BR-LGPD-01, BR-LGPD-02)."""

import hashlib
import hmac
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

from finflow.common.errors import InvalidManagerDocumentError, MissingPiiKeyError
from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj

PII_KEY_VARIABLE = "FINFLOW_PII_KEY"
# 32 bytes é o tamanho do bloco de saída do SHA-256; chave menor enfraquece o HMAC.
MIN_PII_KEY_BYTES = 32
PERSON = "PF"
COMPANY = "PJ"
CPF_LENGTH = 11
# Perder mais de dois zeros à esquerda não é formatação, é documento errado.
MIN_DIGITS_BEFORE_PADDING = CPF_LENGTH - 2
CPF_PATTERN = re.compile(r"[0-9]{11}")
CPF_FORMATTING = re.compile(r"[.\-\s]")


@dataclass(frozen=True)
class ManagerReference:
    """Gestor de um fundo como a Silver guarda: sem CPF em claro e sem nome de pessoa física."""

    manager_key: str
    manager_name: str | None
    manager_person_type: str


def load_pii_key(environment: Mapping[str, str] | None = None) -> bytes:
    """Lê a chave do HMAC; sem ela a Silver do cadastro não roda, nunca cai para CPF em claro."""
    raw_key = (os.environ if environment is None else environment).get(PII_KEY_VARIABLE, "")
    key = raw_key.encode("utf-8")
    if len(key) < MIN_PII_KEY_BYTES:
        raise MissingPiiKeyError(
            f"{PII_KEY_VARIABLE} ausente ou com menos de {MIN_PII_KEY_BYTES} bytes"
        )
    return key


def resolve_manager(
    person_type: str, document: str, name: str, pii_key: bytes
) -> ManagerReference | None:
    """Gestor sem documento é ausência (None); documento fora do formato é erro sem o valor."""
    if not document.strip():
        return None
    normalized_type = person_type.strip().upper()
    if normalized_type == PERSON:
        return ManagerReference(_pseudonymize_cpf(document, pii_key), None, PERSON)
    if normalized_type == COMPANY:
        company_name = name.strip() or None
        return ManagerReference(_normalize_company_document(document), company_name, COMPANY)
    raise InvalidManagerDocumentError(f"tipo de pessoa do gestor desconhecido: {normalized_type!r}")


def _pseudonymize_cpf(document: str, pii_key: bytes) -> str:
    digits = CPF_FORMATTING.sub("", document)
    # O CSV às vezes perde os zeros à esquerda do CPF, como acontece com o CNPJ.
    if digits.isdigit() and len(digits) >= MIN_DIGITS_BEFORE_PADDING:
        digits = digits.zfill(CPF_LENGTH)
    if not CPF_PATTERN.fullmatch(digits):
        raise InvalidManagerDocumentError("CPF do gestor fora do formato de 11 dígitos")
    return hmac.new(pii_key, digits.encode("ascii"), hashlib.sha256).hexdigest()


def _normalize_company_document(document: str) -> str:
    normalized_cnpj = normalize_cnpj(document)
    if not has_valid_check_digits(normalized_cnpj):
        raise InvalidManagerDocumentError("CNPJ do gestor com dígitos verificadores inválidos")
    return normalized_cnpj
