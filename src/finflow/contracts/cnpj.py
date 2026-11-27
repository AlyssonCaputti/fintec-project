"""Normalização e validação de CNPJ, numérico e alfanumérico (BR-KEY-01, BR-KEY-02)."""

import re

CNPJ_LENGTH = 14
FORMATTING_CHARACTERS = re.compile(r"[./\-\s]")
# A partir de julho/2026 a Receita emite CNPJ alfanumérico: 12 posições [0-9A-Z]
# seguidas de 2 dígitos verificadores numéricos.
CNPJ_PATTERN = re.compile(r"[0-9A-Z]{12}[0-9]{2}")
FIRST_DIGIT_WEIGHTS = (5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
SECOND_DIGIT_WEIGHTS = (6, *FIRST_DIGIT_WEIGHTS)
CHARACTER_VALUE_OFFSET = ord("0")
CHECK_DIGIT_MODULUS = 11
# Resto 0 ou 1 vira dígito 0; os demais viram módulo − resto.
SMALLEST_SUBTRACTED_REMAINDER = 2


def normalize_cnpj(raw_cnpj: str) -> str:
    """Remove a máscara; CNPJ só numérico com zeros à esquerda perdidos é completado."""
    normalized_cnpj = FORMATTING_CHARACTERS.sub("", raw_cnpj).upper()
    if normalized_cnpj.isdigit():
        return normalized_cnpj.zfill(CNPJ_LENGTH)
    return normalized_cnpj


def has_valid_check_digits(normalized_cnpj: str) -> bool:
    if not CNPJ_PATTERN.fullmatch(normalized_cnpj):
        return False
    # Sequências repetidas passam no cálculo, mas a Receita não as emite.
    if len(set(normalized_cnpj)) == 1:
        return False
    base_characters = normalized_cnpj[:12]
    first_digit = _check_digit(base_characters, FIRST_DIGIT_WEIGHTS)
    second_digit = _check_digit(base_characters + str(first_digit), SECOND_DIGIT_WEIGHTS)
    return normalized_cnpj[12:] == f"{first_digit}{second_digit}"


def _check_digit(characters: str, weights: tuple[int, ...]) -> int:
    # No alfanumérico, cada caractere vale o código ASCII menos 48 (o "0" vale 0, o "A" vale 17).
    weighted_sum = sum(
        (ord(character) - CHARACTER_VALUE_OFFSET) * weight
        for character, weight in zip(characters, weights, strict=True)
    )
    remainder = weighted_sum % CHECK_DIGIT_MODULUS
    return 0 if remainder < SMALLEST_SUBTRACTED_REMAINDER else CHECK_DIGIT_MODULUS - remainder
