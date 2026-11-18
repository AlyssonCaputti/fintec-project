"""Manifesto de ground truth: cada falha injetada, onde está e o que se espera (BR-FIX-02).

Valido o formato aqui mesmo, sem biblioteca de JSON Schema, para não trazer dependência nova só
para os testes.
"""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from tests.fixtures.fault_generator.base_sample import NaturalKey
from tests.fixtures.fault_generator.fault_catalog import ExpectedStage, FaultExpectation, FaultType

MANIFEST_SCHEMA_VERSION = 1
FIRST_DATA_LINE_NUMBER = 2
RULE_ID_PATTERN = re.compile(r"BR-[A-Z]+-\d{2}")

MANIFEST_FIELDS = frozenset({"schema_version", "seed", "layout", "competence", "files", "faults"})
FILE_FIELDS = frozenset({"file_name", "role", "version", "last_modified", "sha256"})
FILE_ROLES = frozenset({"original", "republished", "isolated"})
FAULT_FIELDS = frozenset(
    {
        "fault_id",
        "fault_type",
        "rule_id",
        "stage",
        "natural_key",
        "occurrences",
        "expected",
        "detail",
    }
)
NATURAL_KEY_FIELDS = frozenset({"cnpj", "subclass_id", "reference_date"})
OCCURRENCE_FIELDS = frozenset({"file_name", "csv_line_number"})
EXPECTED_FIELDS = frozenset(
    {
        "rejection_code",
        "reconciliation_status",
        "ingestion_status",
        "run_status",
        "flag",
        "change_log_field",
    }
)


class ManifestSchemaError(Exception):
    """O manifesto não segue o formato combinado."""

    def __init__(self, location: str, problem: str) -> None:
        super().__init__(f"manifesto inválido em {location}: {problem}")
        self.location = location
        self.problem = problem


@dataclass(frozen=True)
class FaultOccurrence:
    file_name: str
    csv_line_number: int | None

    def as_dict(self) -> dict[str, Any]:
        return {"file_name": self.file_name, "csv_line_number": self.csv_line_number}


@dataclass(frozen=True)
class FaultRecord:
    fault_id: str
    fault_type: FaultType
    expectation: FaultExpectation
    natural_key: NaturalKey | None
    occurrences: tuple[FaultOccurrence, ...]
    detail: Mapping[str, str]

    def as_dict(self) -> dict[str, Any]:
        return {
            "fault_id": self.fault_id,
            "fault_type": str(self.fault_type),
            "rule_id": self.expectation.rule_id,
            "stage": str(self.expectation.stage),
            "natural_key": self.natural_key.as_dict() if self.natural_key else None,
            "occurrences": [occurrence.as_dict() for occurrence in self.occurrences],
            "expected": self.expectation.outcome_as_dict(),
            "detail": dict(self.detail),
        }


def serialize_manifest(document: Mapping[str, Any]) -> bytes:
    """JSON com chaves ordenadas: o mesmo conteúdo sempre gera os mesmos bytes."""
    return (json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode()


def validate_manifest(document: Mapping[str, Any]) -> None:
    """Levanta ManifestSchemaError na primeira divergência do formato."""
    _require_exact_fields(document, MANIFEST_FIELDS, "manifesto")
    _require_type(document["files"], list, "files")
    _require_type(document["faults"], list, "faults")
    file_names = {
        _validate_file_entry(file_entry, f"files[{index}]")
        for index, file_entry in enumerate(document["files"])
    }
    fault_ids = [
        _validate_fault_entry(fault_entry, file_names, f"faults[{index}]")
        for index, fault_entry in enumerate(document["faults"])
    ]
    if len(fault_ids) != len(set(fault_ids)):
        raise ManifestSchemaError("faults", "fault_id repetido")


def _validate_file_entry(file_entry: Any, location: str) -> str:
    _require_exact_fields(file_entry, FILE_FIELDS, location)
    if file_entry["role"] not in FILE_ROLES:
        raise ManifestSchemaError(location, f"role desconhecido: {file_entry['role']!r}")
    _require_type(file_entry["file_name"], str, f"{location}.file_name")
    return file_entry["file_name"]


def _validate_fault_entry(fault_entry: Any, file_names: set[str], location: str) -> str:
    _require_exact_fields(fault_entry, FAULT_FIELDS, location)
    _require_member(fault_entry["fault_type"], {str(item) for item in FaultType}, location)
    _require_member(fault_entry["stage"], {str(item) for item in ExpectedStage}, location)
    if not RULE_ID_PATTERN.fullmatch(str(fault_entry["rule_id"])):
        raise ManifestSchemaError(location, f"rule_id fora do padrão: {fault_entry['rule_id']!r}")
    _validate_natural_key(fault_entry, location)
    _validate_occurrences(fault_entry["occurrences"], file_names, f"{location}.occurrences")
    _require_string_mapping(fault_entry["expected"], EXPECTED_FIELDS, f"{location}.expected")
    _require_string_mapping(fault_entry["detail"], None, f"{location}.detail")
    return fault_entry["fault_id"]


def _validate_natural_key(fault_entry: Mapping[str, Any], location: str) -> None:
    # Falha de arquivo não tem chave: o arquivo inteiro é o objeto rejeitado.
    is_file_level = fault_entry["stage"] == ExpectedStage.FILE
    natural_key = fault_entry["natural_key"]
    if is_file_level:
        if natural_key is not None:
            raise ManifestSchemaError(location, "falha de arquivo não leva natural_key")
        return
    _require_exact_fields(natural_key, NATURAL_KEY_FIELDS, f"{location}.natural_key")
    for field_value in natural_key.values():
        _require_type(field_value, str, f"{location}.natural_key")


def _validate_occurrences(occurrences: Any, file_names: set[str], location: str) -> None:
    _require_type(occurrences, list, location)
    if not occurrences:
        raise ManifestSchemaError(location, "toda falha aparece em pelo menos um arquivo")
    for occurrence in occurrences:
        _require_exact_fields(occurrence, OCCURRENCE_FIELDS, location)
        _require_member(occurrence["file_name"], file_names, location)
        line_number = occurrence["csv_line_number"]
        if line_number is not None and (
            not isinstance(line_number, int) or line_number < FIRST_DATA_LINE_NUMBER
        ):
            raise ManifestSchemaError(location, f"csv_line_number inválido: {line_number!r}")


def _require_string_mapping(
    mapping: Any, expected_fields: frozenset[str] | None, location: str
) -> None:
    if expected_fields is None:
        _require_type(mapping, dict, location)
    else:
        _require_exact_fields(mapping, expected_fields, location)
    for field_value in mapping.values():
        if field_value is not None and not isinstance(field_value, str):
            raise ManifestSchemaError(location, f"valor deveria ser texto: {field_value!r}")


def _require_exact_fields(mapping: Any, expected_fields: frozenset[str], location: str) -> None:
    _require_type(mapping, dict, location)
    if set(mapping) != expected_fields:
        missing_fields = sorted(expected_fields - set(mapping))
        unexpected_fields = sorted(set(mapping) - expected_fields)
        raise ManifestSchemaError(
            location, f"campos faltando {missing_fields}, campos a mais {unexpected_fields}"
        )


def _require_type(field_value: Any, expected_type: type, location: str) -> None:
    if not isinstance(field_value, expected_type):
        raise ManifestSchemaError(location, f"esperava {expected_type.__name__}")


def _require_member(field_value: Any, allowed_values: set[str], location: str) -> None:
    if field_value not in allowed_values:
        raise ManifestSchemaError(location, f"valor desconhecido: {field_value!r}")
