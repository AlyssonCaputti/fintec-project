"""Perfil do cadastro: volume, layout, chaves, CNPJ, situação, gestor PF e hierarquia RCVM 175.

Nenhum valor de CPF, nome de pessoa ou linha bruta sai daqui (BR-LGPD-01, BR-LGPD-03):
o perfil só guarda contagens, nomes de coluna, hashes em memória e categorias fechadas.
"""

import zipfile
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.cnpj import FORMATTING_CHARACTERS, has_valid_check_digits, normalize_cnpj
from finflow.contracts.registry_layouts import (
    HIERARCHY_PARENT_KEY_COLUMNS,
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    RegistryLayout,
    detect_registry_layout,
)
from finflow.profiling.text_checks import is_valid_utf8

# Categoria fechada: qualquer outro valor vira "(outro)" para um documento deslocado de
# coluna nunca acabar escrito no relatório.
KNOWN_PERSON_TYPES = frozenset({"PF", "PJ"})
UNKNOWN_PERSON_TYPE = "(outro)"
EMPTY_CATEGORY = "(vazio)"


@dataclass
class RegistryMemberProfile:
    source_label: str
    source_sha256: str
    member_name: str
    layout: RegistryLayout | None
    unreadable_reason: str | None = None
    row_count: int = 0
    malformed_row_count: int = 0
    non_utf8_row_count: int = 0
    distinct_key_count: int = 0
    duplicate_key_count: int = 0
    identical_duplicate_count: int = 0
    distinct_cnpj_count: int = 0
    masked_cnpj_count: int = 0
    invalid_cnpj_count: int = 0
    empty_values_by_column: Counter[str] = field(default_factory=Counter)
    rows_by_situation: Counter[str] = field(default_factory=Counter)
    rows_by_manager_person_type: Counter[str] = field(default_factory=Counter)
    # Só o nome da coluna que muda entre linhas de mesma chave, nunca o valor.
    columns_differing_in_duplicates: Counter[str] = field(default_factory=Counter)
    # Hashes das chaves só ficam guardados para os níveis que outro nível referencia.
    key_hashes: frozenset[int] = field(default_factory=frozenset, repr=False)
    parent_key_row_counts: Counter[int] = field(default_factory=Counter, repr=False)


@dataclass
class _MemberAccumulator:
    # Guardo hashes, e não valores: o maior membro do cad_fi_hist passa de 500 mil linhas e
    # assim cabe em ~150 MB. A memória é liberada ao fim de cada CSV.
    row_hashes_by_key: dict[int, tuple[int, ...]] = field(default_factory=dict)
    cnpj_hashes: set[int] = field(default_factory=set)


@dataclass(frozen=True)
class HierarchyCheck:
    """Integridade de um nível da hierarquia fundo → classe → subclasse (SPEC §5.3)."""

    child_member: str
    parent_member: str
    child_row_count: int
    orphan_row_count: int
    missing_parent_count: int
    childless_parent_count: int


def profile_registry_file(source_path: Path, source_label: str) -> list[RegistryMemberProfile]:
    """Perfila cada CSV do arquivo isoladamente; um CSV avulso vira um único perfil."""
    source_sha256 = source_path.stem
    if not zipfile.is_zipfile(source_path):
        with source_path.open("rb") as csv_file:
            return [_profile_csv(csv_file, source_label, source_sha256, source_label)]
    with zipfile.ZipFile(source_path) as archive:
        member_names = sorted(name for name in archive.namelist() if name.lower().endswith(".csv"))
        profiles = []
        for member_name in member_names:
            with archive.open(member_name) as member_file:
                profiles.append(_profile_csv(member_file, source_label, source_sha256, member_name))
        return profiles


def _profile_csv(
    csv_file: BinaryIO, source_label: str, source_sha256: str, member_name: str
) -> RegistryMemberProfile:
    raw_lines = iter(csv_file)
    header_line = next(raw_lines, None)
    if header_line is None:
        return RegistryMemberProfile(
            source_label, source_sha256, member_name, None, "arquivo vazio"
        )
    try:
        layout = detect_registry_layout(header_line.decode(SOURCE_ENCODING))
    except UnknownLayoutError as error:
        # O cabeçalho não tem dado pessoal; mostrar o layout novo é o objetivo do perfil.
        return RegistryMemberProfile(source_label, source_sha256, member_name, None, str(error))
    profile = RegistryMemberProfile(source_label, source_sha256, member_name, layout)
    accumulator = _MemberAccumulator()
    for raw_line in raw_lines:
        _profile_row(profile, accumulator, layout, raw_line)
    profile.distinct_key_count = len(accumulator.row_hashes_by_key)
    profile.distinct_cnpj_count = len(accumulator.cnpj_hashes)
    if _is_hierarchy_parent(layout):
        profile.key_hashes = frozenset(accumulator.row_hashes_by_key)
    return profile


def _is_hierarchy_parent(layout: RegistryLayout) -> bool:
    return len(layout.key_columns) == 1 and layout.key_columns[0] in HIERARCHY_PARENT_KEY_COLUMNS


def _profile_row(
    profile: RegistryMemberProfile,
    accumulator: _MemberAccumulator,
    layout: RegistryLayout,
    raw_line: bytes,
) -> None:
    profile.row_count += 1
    if not is_valid_utf8(raw_line):
        profile.non_utf8_row_count += 1
    values = raw_line.decode(SOURCE_ENCODING).rstrip("\r\n").split(SOURCE_DELIMITER)
    if len(values) != len(layout.columns):
        profile.malformed_row_count += 1
        return
    row = dict(zip(layout.columns, values, strict=True))
    _count_empty_values(profile, row)
    _track_key(profile, accumulator, layout, row)
    _track_cnpj(profile, accumulator, layout, row)
    _track_categories(profile, layout, row)


def _count_empty_values(profile: RegistryMemberProfile, row: dict[str, str]) -> None:
    for column, value in row.items():
        if not value.strip():
            profile.empty_values_by_column[column] += 1


def _track_key(
    profile: RegistryMemberProfile,
    accumulator: _MemberAccumulator,
    layout: RegistryLayout,
    row: dict[str, str],
) -> None:
    key_hash = hash(tuple(row[column].strip() for column in layout.key_columns))
    row_hashes = tuple(hash(value) for value in row.values())
    first_row_hashes = accumulator.row_hashes_by_key.get(key_hash)
    if first_row_hashes is None:
        accumulator.row_hashes_by_key[key_hash] = row_hashes
    else:
        _compare_with_first_row(profile, layout, first_row_hashes, row_hashes)
    if layout.parent_key_column:
        profile.parent_key_row_counts[hash((row[layout.parent_key_column].strip(),))] += 1


def _compare_with_first_row(
    profile: RegistryMemberProfile,
    layout: RegistryLayout,
    first_row_hashes: tuple[int, ...],
    row_hashes: tuple[int, ...],
) -> None:
    profile.duplicate_key_count += 1
    differing_columns = [
        column
        for column, first_hash, current_hash in zip(
            layout.columns, first_row_hashes, row_hashes, strict=True
        )
        if first_hash != current_hash
    ]
    if not differing_columns:
        profile.identical_duplicate_count += 1
    profile.columns_differing_in_duplicates.update(differing_columns)


def _track_cnpj(
    profile: RegistryMemberProfile,
    accumulator: _MemberAccumulator,
    layout: RegistryLayout,
    row: dict[str, str],
) -> None:
    raw_cnpj = row[layout.cnpj_column].strip() if layout.cnpj_column else ""
    if not raw_cnpj:
        return
    if FORMATTING_CHARACTERS.search(raw_cnpj):
        profile.masked_cnpj_count += 1
    cnpj = normalize_cnpj(raw_cnpj)
    if not has_valid_check_digits(cnpj):
        profile.invalid_cnpj_count += 1
    accumulator.cnpj_hashes.add(hash(cnpj))


def _track_categories(
    profile: RegistryMemberProfile, layout: RegistryLayout, row: dict[str, str]
) -> None:
    if layout.situation_column:
        situation = row[layout.situation_column].strip()
        profile.rows_by_situation[situation or EMPTY_CATEGORY] += 1
    if layout.manager_person_type_column:
        person_type = row[layout.manager_person_type_column].strip().upper()
        profile.rows_by_manager_person_type[_person_type_category(person_type)] += 1


def _person_type_category(person_type: str) -> str:
    if not person_type:
        return EMPTY_CATEGORY
    return person_type if person_type in KNOWN_PERSON_TYPES else UNKNOWN_PERSON_TYPE


def check_hierarchy(profiles: Iterable[RegistryMemberProfile]) -> list[HierarchyCheck]:
    """Compara cada nível com o nível acima dentro da mesma versão do arquivo."""
    readable_profiles = [profile for profile in profiles if profile.layout is not None]
    checks = []
    for child in readable_profiles:
        parent = _find_parent(child, readable_profiles)
        if parent is not None:
            checks.append(_compare_with_parent(child, parent))
    return checks


def _find_parent(
    child: RegistryMemberProfile, candidates: list[RegistryMemberProfile]
) -> RegistryMemberProfile | None:
    parent_key_column = child.layout.parent_key_column if child.layout else None
    if parent_key_column is None:
        return None
    return next(
        (
            candidate
            for candidate in candidates
            if candidate.source_sha256 == child.source_sha256
            and candidate.layout is not None
            and candidate.layout.key_columns == (parent_key_column,)
        ),
        None,
    )


def _compare_with_parent(
    child: RegistryMemberProfile, parent: RegistryMemberProfile
) -> HierarchyCheck:
    referenced_parents = set(child.parent_key_row_counts)
    missing_parents = referenced_parents - parent.key_hashes
    return HierarchyCheck(
        child_member=child.member_name,
        parent_member=parent.member_name,
        child_row_count=child.row_count - child.malformed_row_count,
        orphan_row_count=sum(child.parent_key_row_counts[key] for key in missing_parents),
        missing_parent_count=len(missing_parents),
        childless_parent_count=len(parent.key_hashes - referenced_parents),
    )


def iter_latest_snapshots(
    landing_directory: Path, sources: Iterable[tuple[str, str]]
) -> Iterator[tuple[Path, str]]:
    """Para cada (fonte, rótulo), devolve a versão mais recente da landing, se houver."""
    for source_name, source_label in sources:
        snapshot_paths = list((landing_directory / source_name / "snapshot").glob("*.*"))
        if snapshot_paths:
            # Cada captura diária vira um arquivo novo; perfilar todas repetiria o mesmo cadastro.
            yield max(snapshot_paths, key=lambda path: path.stat().st_mtime_ns), source_label
