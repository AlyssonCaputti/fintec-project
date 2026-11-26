"""Cenário padrão do export de fixtures: a seed e as falhas de linha e de republicação."""

from tests.fixtures.fault_generator.fault_catalog import FaultType

EXPORT_SEED = 20261015
# As falhas de arquivo (ZIP truncado, cabeçalho novo) não chegam à Silver, então ficam de fora.
EXPORT_FAULTS = [
    FaultType.EXTRA_COLUMN,
    FaultType.INVALID_CNPJ_CHECK_DIGIT,
    FaultType.ZERO_QUOTA,
    FaultType.NEGATIVE_FLOW,
    FaultType.UNPARSEABLE_DATE,
    FaultType.DUPLICATE_KEY,
    FaultType.LATIN1_TEXT,
    FaultType.BUSINESS_DAY_GAP,
    FaultType.NAV_IDENTITY_BREAK,
    FaultType.RETROACTIVE_CORRECTION,
    FaultType.MISSING_IN_LATEST,
]
