"""Tipos de falha injetáveis e o que o pipeline deve fazer com cada um (BR-FIX-02, BR-FIX-03)."""

from dataclasses import dataclass
from enum import StrEnum


class FaultType(StrEnum):
    TRUNCATED_ZIP = "TRUNCATED_ZIP"
    UNKNOWN_HEADER = "UNKNOWN_HEADER"
    EXTRA_COLUMN = "EXTRA_COLUMN"
    INVALID_CNPJ_CHECK_DIGIT = "INVALID_CNPJ_CHECK_DIGIT"
    ZERO_QUOTA = "ZERO_QUOTA"
    NEGATIVE_FLOW = "NEGATIVE_FLOW"
    UNPARSEABLE_DATE = "UNPARSEABLE_DATE"
    DUPLICATE_KEY = "DUPLICATE_KEY"
    LATIN1_TEXT = "LATIN1_TEXT"
    INVALID_ENCODING = "INVALID_ENCODING"
    BUSINESS_DAY_GAP = "BUSINESS_DAY_GAP"
    NAV_IDENTITY_BREAK = "NAV_IDENTITY_BREAK"
    RETROACTIVE_CORRECTION = "RETROACTIVE_CORRECTION"
    MISSING_IN_LATEST = "MISSING_IN_LATEST"


class ExpectedStage(StrEnum):
    """Onde a falha precisa aparecer para contar como detectada."""

    FILE = "file"
    QUARANTINE = "quarantine"
    ACCEPTED = "accepted"
    CHANGE_DATA_CAPTURE = "change_data_capture"
    RECONCILIATION = "reconciliation"


@dataclass(frozen=True)
class FaultExpectation:
    rule_id: str
    stage: ExpectedStage
    rejection_code: str | None = None
    reconciliation_status: str | None = None
    ingestion_status: str | None = None
    run_status: str | None = None
    flag: str | None = None
    change_log_field: str | None = None

    def outcome_as_dict(self) -> dict[str, str | None]:
        return {
            "rejection_code": self.rejection_code,
            "reconciliation_status": self.reconciliation_status,
            "ingestion_status": self.ingestion_status,
            "run_status": self.run_status,
            "flag": self.flag,
            "change_log_field": self.change_log_field,
        }


FAULT_EXPECTATIONS: dict[FaultType, FaultExpectation] = {
    # O critério da fase 2 é "ZIP corrompido ⇒ FAILED sem afetar os demais": o run fecha PARTIAL.
    FaultType.TRUNCATED_ZIP: FaultExpectation(
        "BR-RUN-02", ExpectedStage.FILE, ingestion_status="FAILED", run_status="PARTIAL"
    ),
    FaultType.UNKNOWN_HEADER: FaultExpectation(
        "BR-LAY-01",
        ExpectedStage.FILE,
        rejection_code="UNKNOWN_LAYOUT",
        ingestion_status="QUARANTINED_UNKNOWN_LAYOUT",
    ),
    FaultType.EXTRA_COLUMN: FaultExpectation(
        "BR-VAL-01", ExpectedStage.QUARANTINE, rejection_code="MALFORMED_LINE"
    ),
    FaultType.INVALID_CNPJ_CHECK_DIGIT: FaultExpectation(
        "BR-VAL-03", ExpectedStage.QUARANTINE, rejection_code="INVALID_CNPJ"
    ),
    FaultType.ZERO_QUOTA: FaultExpectation(
        "BR-VAL-06", ExpectedStage.QUARANTINE, rejection_code="NON_POSITIVE_QUOTA"
    ),
    FaultType.NEGATIVE_FLOW: FaultExpectation(
        "BR-VAL-07", ExpectedStage.QUARANTINE, rejection_code="NEGATIVE_FLOW"
    ),
    FaultType.UNPARSEABLE_DATE: FaultExpectation(
        "BR-VAL-04", ExpectedStage.QUARANTINE, rejection_code="INVALID_DATE"
    ),
    FaultType.DUPLICATE_KEY: FaultExpectation(
        "BR-VAL-10", ExpectedStage.QUARANTINE, rejection_code="DUPLICATE_IN_FILE"
    ),
    # Texto latin-1 é o normal da fonte: a linha tem de entrar com o acento preservado.
    FaultType.LATIN1_TEXT: FaultExpectation("BR-LAY-04", ExpectedStage.ACCEPTED),
    # Texto gravado em UTF-8 dentro do CSV latin-1. A leitura continua latin-1 (BR-LAY-04) e não
    # há código de rejeição para isso: a linha entra e o efeito observável é o mojibake no campo.
    FaultType.INVALID_ENCODING: FaultExpectation("BR-LAY-04", ExpectedStage.ACCEPTED),
    FaultType.BUSINESS_DAY_GAP: FaultExpectation(
        "BR-REC-03", ExpectedStage.RECONCILIATION, reconciliation_status="GAP"
    ),
    FaultType.NAV_IDENTITY_BREAK: FaultExpectation(
        "BR-REC-01", ExpectedStage.RECONCILIATION, reconciliation_status="DIVERGENT"
    ),
    # Uma linha em fund_daily_changes por campo alterado; aqui só o total_value muda.
    FaultType.RETROACTIVE_CORRECTION: FaultExpectation(
        "BR-CDC-02", ExpectedStage.CHANGE_DATA_CAPTURE, change_log_field="total_value"
    ),
    FaultType.MISSING_IN_LATEST: FaultExpectation(
        "BR-CDC-04", ExpectedStage.CHANGE_DATA_CAPTURE, flag="flag_missing_in_latest"
    ),
}

FILE_LEVEL_FAULTS = frozenset({FaultType.TRUNCATED_ZIP, FaultType.UNKNOWN_HEADER})
REPUBLICATION_FAULTS = frozenset({FaultType.RETROACTIVE_CORRECTION, FaultType.MISSING_IN_LATEST})
ROW_LEVEL_FAULTS = frozenset(FaultType) - FILE_LEVEL_FAULTS - REPUBLICATION_FAULTS
CANONICAL_FAULT_ORDER = tuple(FaultType)


def order_faults_canonically(fault_types: list[FaultType]) -> list[FaultType]:
    """Ordem fixa de injeção, para o resultado não depender da ordem pedida."""
    return sorted(fault_types, key=CANONICAL_FAULT_ORDER.index)
