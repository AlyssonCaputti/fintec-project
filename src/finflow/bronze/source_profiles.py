"""Como cada família de fontes entra na Bronze: formato do arquivo, layouts, partição e tabela.

O informe diário, o cadastro e o CDI compartilham a ingestão (staging, commit idempotente por CSV,
registro no banco de controle); o que muda está todo aqui.
"""

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.fund_daily_layouts import (
    LAYOUT_COLUMNS as FUND_DAILY_LAYOUT_COLUMNS,
)
from finflow.contracts.fund_daily_layouts import (
    competence_of_member,
    detect_layout,
)
from finflow.contracts.registry_layouts import (
    LEGACY_FUND,
    LEGACY_HISTORY_LAYOUTS,
    RCVM175_CLASS,
    RCVM175_FUND,
    RCVM175_SUBCLASS,
    RegistryLayout,
    detect_registry_layout,
)

CDI_LAYOUT_NAME = "SGS_12"
CDI_COLUMNS = ("data", "valor")


class InputFormat(StrEnum):
    ZIP_OF_CSV = "ZIP_OF_CSV"
    PLAIN_CSV = "PLAIN_CSV"
    SGS_JSON = "SGS_JSON"


@dataclass(frozen=True)
class DetectedLayout:
    name: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class BronzeSourceProfile:
    table_name: str
    sources: tuple[str, ...]
    input_format: InputFormat
    # Partição Delta: `_competence` (mês) no informe e no CDI, `_snapshot_date` no cadastro.
    partition_column: str
    # União das colunas dos layouts da tabela; a que o layout não tem fica nula (SDD §5.3).
    union_columns: tuple[str, ...]
    detect_layout: Callable[[str], DetectedLayout]
    partition_of_member: Callable[[str, str], str]
    # Nome do único membro quando o arquivo não é um ZIP.
    single_member_name: str | None = None

    @property
    def is_snapshot(self) -> bool:
        return self.partition_column == SNAPSHOT_DATE_COLUMN


COMPETENCE_COLUMN = "_competence"
SNAPSHOT_DATE_COLUMN = "_snapshot_date"


def _detect_fund_daily_layout(header_line: str) -> DetectedLayout:
    layout = detect_layout(header_line)
    return DetectedLayout(layout.value, FUND_DAILY_LAYOUT_COLUMNS[layout])


def _detect_registry_layout_of(
    layouts: tuple[RegistryLayout, ...],
) -> Callable[[str], DetectedLayout]:
    names = {layout.name for layout in layouts}

    def detect(header_line: str) -> DetectedLayout:
        layout = detect_registry_layout(header_line)
        if layout.name not in names:
            # Um CSV de outra família dentro do ZIP não pertence a esta tabela.
            raise UnknownLayoutError(header_line, frozenset(_columns_of(layouts)))
        return DetectedLayout(layout.name, layout.columns)

    return detect


def _columns_of(layouts: tuple[RegistryLayout, ...]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(column for layout in layouts for column in layout.columns))


def _detect_cdi_layout(_header_line: str) -> DetectedLayout:
    return DetectedLayout(CDI_LAYOUT_NAME, CDI_COLUMNS)


def _partition_is_the_version(_member_name: str, version_partition: str) -> str:
    return version_partition


FUND_DAILY_PROFILE = BronzeSourceProfile(
    table_name="fund_daily_report",
    sources=("fund_daily_report", "fund_daily_report_history"),
    input_format=InputFormat.ZIP_OF_CSV,
    partition_column=COMPETENCE_COLUMN,
    union_columns=tuple(
        dict.fromkeys(
            column for columns in FUND_DAILY_LAYOUT_COLUMNS.values() for column in columns
        )
    ),
    detect_layout=_detect_fund_daily_layout,
    partition_of_member=competence_of_member,
)

# registro_fundo_classe.zip traz fundo, classe e subclasse no mesmo ZIP.
_FUND_REGISTRY_LAYOUTS = (RCVM175_FUND, RCVM175_CLASS, RCVM175_SUBCLASS)

FUND_REGISTRY_PROFILE = BronzeSourceProfile(
    table_name="fund_registry",
    sources=("fund_registry",),
    input_format=InputFormat.ZIP_OF_CSV,
    partition_column=SNAPSHOT_DATE_COLUMN,
    union_columns=_columns_of(_FUND_REGISTRY_LAYOUTS),
    detect_layout=_detect_registry_layout_of(_FUND_REGISTRY_LAYOUTS),
    partition_of_member=_partition_is_the_version,
)

LEGACY_FUND_REGISTRY_PROFILE = BronzeSourceProfile(
    table_name="legacy_fund_registry",
    sources=("legacy_fund_registry",),
    input_format=InputFormat.PLAIN_CSV,
    partition_column=SNAPSHOT_DATE_COLUMN,
    union_columns=LEGACY_FUND.columns,
    detect_layout=_detect_registry_layout_of((LEGACY_FUND,)),
    partition_of_member=_partition_is_the_version,
    single_member_name="cad_fi.csv",
)

LEGACY_FUND_REGISTRY_HISTORY_PROFILE = BronzeSourceProfile(
    table_name="legacy_fund_registry_history",
    sources=("legacy_fund_registry_history",),
    input_format=InputFormat.ZIP_OF_CSV,
    partition_column=SNAPSHOT_DATE_COLUMN,
    union_columns=_columns_of(LEGACY_HISTORY_LAYOUTS),
    detect_layout=_detect_registry_layout_of(LEGACY_HISTORY_LAYOUTS),
    partition_of_member=_partition_is_the_version,
)

CDI_PROFILE = BronzeSourceProfile(
    table_name="cdi_daily_rate",
    sources=("cdi_daily_rate",),
    input_format=InputFormat.SGS_JSON,
    partition_column=COMPETENCE_COLUMN,
    union_columns=CDI_COLUMNS,
    detect_layout=_detect_cdi_layout,
    partition_of_member=_partition_is_the_version,
    single_member_name="sgs_12.json",
)

ALL_PROFILES = (
    FUND_DAILY_PROFILE,
    FUND_REGISTRY_PROFILE,
    LEGACY_FUND_REGISTRY_PROFILE,
    LEGACY_FUND_REGISTRY_HISTORY_PROFILE,
    CDI_PROFILE,
)
