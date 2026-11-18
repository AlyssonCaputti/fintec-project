"""Monta um cenário de falhas: ZIPs no formato da CVM e o manifesto com o ground truth (BR-FIX).

Arquivos de um cenário:
- `original`: a primeira versão da competência, com as falhas de linha;
- `republished`: a segunda versão da mesma competência, só quando há falha de republicação
  (correção retroativa, chave removida); repete as falhas de linha da original;
- `isolated`: um arquivo por falha de arquivo (ZIP truncado, cabeçalho novo), feito da base
  limpa, para ser processado fora da cadeia de versões.

Nada depende de relógio nem de aleatoriedade fora da seed: mesma seed e mesmas falhas geram os
mesmos bytes, em qualquer ordem que as falhas sejam pedidas.
"""

import hashlib
import random
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any

from finflow.contracts.fund_daily_layouts import FundDailyLayout
from tests.fixtures.fault_generator.base_sample import (
    BASE_SAMPLE_COMPETENCE,
    FundDailyRow,
    group_rows_by_series,
    load_base_rows,
)
from tests.fixtures.fault_generator.fault_catalog import (
    FAULT_EXPECTATIONS,
    FILE_LEVEL_FAULTS,
    REPUBLICATION_FAULTS,
    FaultType,
    order_faults_canonically,
)
from tests.fixtures.fault_generator.injections import (
    REPUBLICATION_FAULT_BUILDERS,
    ROW_FAULT_BUILDERS,
    InjectedFault,
    PlannedLine,
)
from tests.fixtures.fault_generator.manifest import (
    FIRST_DATA_LINE_NUMBER,
    MANIFEST_SCHEMA_VERSION,
    FaultOccurrence,
    FaultRecord,
    serialize_manifest,
)
from tests.fixtures.fault_generator.rendering import render_csv, zip_single_csv
from tests.fixtures.fault_generator.targeting import allocate_targets

COMPETENCE_TOKEN = BASE_SAMPLE_COMPETENCE.replace("-", "")
CSV_NAME = f"inf_diario_fi_{COMPETENCE_TOKEN}.csv"
MANIFEST_FILE_NAME = "manifest.json"
ORIGINAL_LAST_MODIFIED = "2026-11-01T03:00:00+00:00"
REPUBLISHED_LAST_MODIFIED = "2026-11-08T03:00:00+00:00"
ORIGINAL_VERSION = 1
REPUBLISHED_VERSION = 2
UNKNOWN_HEADER_COLUMN = "VL_PATRIM_LIQ_AJUSTADO"
UNKNOWN_HEADER_VALUE = "0.00"
LAYOUTS_WITHOUT_FUND_TYPE = frozenset({FundDailyLayout.V0_HISTORY})
# Falhas que escrevem no tipo do fundo, coluna que o V0 não tem.
TEXT_FIELD_FAULTS = frozenset({FaultType.LATIN1_TEXT, FaultType.INVALID_ENCODING})
ALL_FAULT_TYPES = tuple(FaultType)


class UnsupportedFaultError(Exception):
    """A falha pedida não tem como existir no layout escolhido."""

    def __init__(self, fault_type: FaultType, layout: FundDailyLayout) -> None:
        super().__init__(f"{fault_type} não se aplica ao layout {layout}")
        self.fault_type = fault_type
        self.layout = layout


@dataclass(frozen=True)
class ScenarioFile:
    path: Path
    role: str
    version: int | None
    last_modified: str
    sha256: str

    def as_manifest_entry(self) -> dict[str, Any]:
        return {
            "file_name": self.path.name,
            "role": self.role,
            "version": self.version,
            "last_modified": self.last_modified,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class Scenario:
    seed: int
    layout: FundDailyLayout
    files: tuple[ScenarioFile, ...]
    manifest_path: Path
    manifest: dict[str, Any]

    def file_with_role(self, role: str) -> ScenarioFile:
        return next(scenario_file for scenario_file in self.files if scenario_file.role == role)


# Assinatura da fixture `fault_scenario_factory`: (seed, faults, layout=V2) -> Scenario.
FaultScenarioFactory = Callable[..., Scenario]


@dataclass(frozen=True)
class _PlannedFault:
    fault_id: str
    fault_type: FaultType


def build_fault_scenario(
    seed: int,
    faults: list[FaultType],
    output_dir: Path,
    layout: FundDailyLayout = FundDailyLayout.V2_CLASS,
) -> Scenario:
    """Gera os arquivos do cenário em `output_dir` e devolve caminhos e manifesto (BR-FIX-01)."""
    planned_faults = _plan_faults(faults, layout)
    base_rows = _base_rows_for_layout(layout)
    original_lines = [PlannedLine(row) for row in base_rows]
    # A seed só escolhe as células; não há segredo nenhum a proteger aqui.
    random_generator = random.Random(seed)  # noqa: S311
    injected_faults, republished_lines = _inject_faults(
        planned_faults, base_rows, original_lines, random_generator
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    lines_by_file = _write_version_files(original_lines, republished_lines, layout, output_dir)
    isolated_files = _write_isolated_files(planned_faults, base_rows, layout, output_dir)
    fault_records = _build_fault_records(
        planned_faults, injected_faults, lines_by_file, isolated_files
    )
    scenario_files = (
        *(scenario_file for scenario_file, _ in lines_by_file),
        *isolated_files.values(),
    )
    manifest = _manifest_document(seed, layout, scenario_files, fault_records)
    manifest_path = output_dir / MANIFEST_FILE_NAME
    manifest_path.write_bytes(serialize_manifest(manifest))
    return Scenario(seed, layout, scenario_files, manifest_path, manifest)


def build_republished_file_scenario(seed: int, output_dir: Path) -> Scenario:
    """Duas versões da mesma competência: correção retroativa e chave removida (BR-CDC)."""
    return build_fault_scenario(
        seed, [FaultType.RETROACTIVE_CORRECTION, FaultType.MISSING_IN_LATEST], output_dir
    )


def _plan_faults(faults: list[FaultType], layout: FundDailyLayout) -> list[_PlannedFault]:
    text_field_faults = sorted(TEXT_FIELD_FAULTS.intersection(faults))
    if layout in LAYOUTS_WITHOUT_FUND_TYPE and text_field_faults:
        raise UnsupportedFaultError(text_field_faults[0], layout)
    return [
        _PlannedFault(f"F{position:02d}", fault_type)
        for position, fault_type in enumerate(order_faults_canonically(faults), start=1)
    ]


def _base_rows_for_layout(layout: FundDailyLayout) -> tuple[FundDailyRow, ...]:
    # Antes do V2 não existe subclasse; as linhas de subclasse colidiriam na chave da classe.
    rows = load_base_rows()
    if layout is FundDailyLayout.V2_CLASS:
        return rows
    return tuple(row for row in rows if not row.subclass_id)


def _inject_faults(
    planned_faults: list[_PlannedFault],
    base_rows: tuple[FundDailyRow, ...],
    original_lines: list[PlannedLine],
    random_generator: random.Random,
) -> tuple[dict[str, InjectedFault], list[PlannedLine] | None]:
    line_faults = [fault for fault in planned_faults if fault.fault_type not in FILE_LEVEL_FAULTS]
    targets = allocate_targets(
        group_rows_by_series(base_rows),
        [(fault.fault_id, fault.fault_type) for fault in line_faults],
        random_generator,
    )
    row_faults = [fault for fault in line_faults if fault.fault_type not in REPUBLICATION_FAULTS]
    injected_faults: dict[str, InjectedFault] = {}
    for fault in row_faults:
        builder = ROW_FAULT_BUILDERS[fault.fault_type]
        injected_faults[fault.fault_id] = builder(original_lines, targets[fault.fault_id])
    republication_faults = [
        fault for fault in line_faults if fault.fault_type in REPUBLICATION_FAULTS
    ]
    if not republication_faults:
        return injected_faults, None
    # A republicada repete as falhas de linha da original; só as de republicação a diferenciam.
    republished_lines = list(original_lines)
    for fault in republication_faults:
        builder = REPUBLICATION_FAULT_BUILDERS[fault.fault_type]
        target = targets[fault.fault_id]
        injected_faults[fault.fault_id] = builder(original_lines, republished_lines, target)
    return injected_faults, republished_lines


def _write_version_files(
    original_lines: list[PlannedLine],
    republished_lines: list[PlannedLine] | None,
    layout: FundDailyLayout,
    output_dir: Path,
) -> list[tuple[ScenarioFile, list[PlannedLine]]]:
    versions = [("original", ORIGINAL_VERSION, ORIGINAL_LAST_MODIFIED, original_lines)]
    if republished_lines is not None:
        versions.append(
            ("republished", REPUBLISHED_VERSION, REPUBLISHED_LAST_MODIFIED, republished_lines)
        )
    lines_by_file: list[tuple[ScenarioFile, list[PlannedLine]]] = []
    for role, version, last_modified, lines in versions:
        csv_content = render_csv([line.row for line in lines], layout)
        file_name = f"inf_diario_fi_{COMPETENCE_TOKEN}_v{version}.zip"
        zip_content = zip_single_csv(CSV_NAME, csv_content, _zip_timestamp(last_modified))
        scenario_file = _write_file(
            output_dir / file_name, zip_content, role, version, last_modified
        )
        lines_by_file.append((scenario_file, lines))
    return lines_by_file


def _write_isolated_files(
    planned_faults: list[_PlannedFault],
    base_rows: tuple[FundDailyRow, ...],
    layout: FundDailyLayout,
    output_dir: Path,
) -> dict[str, ScenarioFile]:
    isolated_files: dict[str, ScenarioFile] = {}
    for fault in planned_faults:
        if fault.fault_type not in FILE_LEVEL_FAULTS:
            continue
        zip_content = _isolated_file_content(fault.fault_type, base_rows, layout)
        file_name = (
            f"inf_diario_fi_{COMPETENCE_TOKEN}_{fault.fault_id.lower()}"
            f"_{fault.fault_type.lower()}.zip"
        )
        isolated_files[fault.fault_id] = _write_file(
            output_dir / file_name, zip_content, "isolated", None, ORIGINAL_LAST_MODIFIED
        )
    return isolated_files


def _isolated_file_content(
    fault_type: FaultType, base_rows: tuple[FundDailyRow, ...], layout: FundDailyLayout
) -> bytes:
    timestamp = _zip_timestamp(ORIGINAL_LAST_MODIFIED)
    if fault_type is FaultType.UNKNOWN_HEADER:
        widened_rows = [replace(row, extra_fields=(UNKNOWN_HEADER_VALUE,)) for row in base_rows]
        csv_content = render_csv(widened_rows, layout, (UNKNOWN_HEADER_COLUMN,))
        return zip_single_csv(CSV_NAME, csv_content, timestamp)
    complete_zip = zip_single_csv(CSV_NAME, render_csv(list(base_rows), layout), timestamp)
    # Corto no meio, como um download interrompido: some o diretório central do ZIP.
    return complete_zip[: len(complete_zip) // 2]


def _build_fault_records(
    planned_faults: list[_PlannedFault],
    injected_faults: dict[str, InjectedFault],
    lines_by_file: list[tuple[ScenarioFile, list[PlannedLine]]],
    isolated_files: dict[str, ScenarioFile],
) -> list[FaultRecord]:
    fault_records = []
    for fault in planned_faults:
        expectation = FAULT_EXPECTATIONS[fault.fault_type]
        if fault.fault_id in isolated_files:
            occurrence = FaultOccurrence(isolated_files[fault.fault_id].path.name, None)
            fault_records.append(
                FaultRecord(fault.fault_id, fault.fault_type, expectation, None, (occurrence,), {})
            )
            continue
        injected = injected_faults[fault.fault_id]
        occurrences = _occurrences_of(fault.fault_id, lines_by_file)
        fault_records.append(
            FaultRecord(
                fault.fault_id,
                fault.fault_type,
                expectation,
                injected.natural_key,
                occurrences,
                injected.detail,
            )
        )
    return fault_records


def _occurrences_of(
    fault_id: str, lines_by_file: list[tuple[ScenarioFile, list[PlannedLine]]]
) -> tuple[FaultOccurrence, ...]:
    return tuple(
        FaultOccurrence(scenario_file.path.name, index + FIRST_DATA_LINE_NUMBER)
        for scenario_file, lines in lines_by_file
        for index, line in enumerate(lines)
        if line.fault_id == fault_id
    )


def _manifest_document(
    seed: int,
    layout: FundDailyLayout,
    scenario_files: tuple[ScenarioFile, ...],
    fault_records: list[FaultRecord],
) -> dict[str, Any]:
    return {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "seed": seed,
        "layout": str(layout),
        "competence": BASE_SAMPLE_COMPETENCE,
        "files": [scenario_file.as_manifest_entry() for scenario_file in scenario_files],
        "faults": [fault_record.as_dict() for fault_record in fault_records],
    }


def _write_file(
    path: Path, content: bytes, role: str, version: int | None, last_modified: str
) -> ScenarioFile:
    path.write_bytes(content)
    return ScenarioFile(path, role, version, last_modified, hashlib.sha256(content).hexdigest())


def _zip_timestamp(last_modified: str) -> tuple[int, int, int, int, int, int]:
    moment = datetime.fromisoformat(last_modified)
    return (moment.year, moment.month, moment.day, moment.hour, moment.minute, moment.second)
