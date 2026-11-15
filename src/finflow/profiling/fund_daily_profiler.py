"""Perfil do informe diário: volume, layout, encoding, nulos, chaves e faixa de datas."""

import zipfile
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.contracts.fund_daily_layouts import (
    LAYOUT_COLUMNS,
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    FundDailyLayout,
    cnpj_column,
    detect_layout,
    subclass_column,
)

FUND_TYPE_COLUMNS = ("TP_FUNDO", "TP_FUNDO_CLASSE")
MAX_REPORTED_DUPLICATE_KEYS = 20

NaturalKey = tuple[str, str, str]


@dataclass
class CsvMemberProfile:
    archive_name: str
    member_name: str
    layout: FundDailyLayout | None
    unreadable_reason: str | None = None
    row_count: int = 0
    malformed_row_count: int = 0
    non_utf8_row_count: int = 0
    invalid_cnpj_count: int = 0
    duplicate_key_count: int = 0
    distinct_cnpj_count: int = 0
    min_reference_date: str | None = None
    max_reference_date: str | None = None
    duplicate_keys: list[NaturalKey] = field(default_factory=list)
    empty_values_by_column: Counter[str] = field(default_factory=Counter)
    rows_by_fund_type: Counter[str] = field(default_factory=Counter)


def profile_archive(archive_path: Path) -> list[CsvMemberProfile]:
    """Perfila cada CSV do ZIP separadamente: o layout pode mudar dentro do arquivo (BR-LAY-05)."""
    with zipfile.ZipFile(archive_path) as archive:
        return [
            _profile_member(archive, member_name, archive_path.name)
            for member_name in sorted(archive.namelist())
            if member_name.lower().endswith(".csv")
        ]


def _profile_member(
    archive: zipfile.ZipFile, member_name: str, archive_name: str
) -> CsvMemberProfile:
    with archive.open(member_name) as member_file:
        raw_lines = iter(member_file)
        header_line = next(raw_lines, None)
        if header_line is None:
            return CsvMemberProfile(archive_name, member_name, None, "arquivo vazio")
        try:
            layout = detect_layout(header_line.decode(SOURCE_ENCODING))
        except UnknownLayoutError as error:
            # Layout novo é justamente o que o profiling precisa mostrar, não esconder.
            return CsvMemberProfile(archive_name, member_name, None, str(error))
        profile = CsvMemberProfile(archive_name, member_name, layout)
        accumulator = _KeyAccumulator()
        for raw_line in raw_lines:
            _profile_row(profile, accumulator, raw_line)
    profile.duplicate_key_count = accumulator.duplicate_count
    profile.duplicate_keys = accumulator.reported_duplicate_keys
    profile.distinct_cnpj_count = len(accumulator.seen_cnpjs)
    return profile


@dataclass
class _KeyAccumulator:
    # Guardo o hash da chave, e não a tupla, para caber um mês inteiro (~540 mil linhas) em memória.
    # Colisão de hash de 64 bits nesse volume tem chance da ordem de 1e-8; aceitável num perfil.
    seen_key_hashes: set[int] = field(default_factory=set)
    seen_cnpjs: set[str] = field(default_factory=set)
    reported_duplicate_keys: list[NaturalKey] = field(default_factory=list)
    duplicate_count: int = 0

    def add(self, natural_key: NaturalKey) -> None:
        key_hash = hash(natural_key)
        if key_hash in self.seen_key_hashes:
            self.duplicate_count += 1
            if len(self.reported_duplicate_keys) < MAX_REPORTED_DUPLICATE_KEYS:
                self.reported_duplicate_keys.append(natural_key)
        self.seen_key_hashes.add(key_hash)
        self.seen_cnpjs.add(natural_key[0])


def _profile_row(profile: CsvMemberProfile, accumulator: _KeyAccumulator, raw_line: bytes) -> None:
    profile.row_count += 1
    if not _is_valid_utf8(raw_line):
        profile.non_utf8_row_count += 1
    values = raw_line.decode(SOURCE_ENCODING).rstrip("\r\n").split(SOURCE_DELIMITER)
    columns = LAYOUT_COLUMNS[profile.layout]
    if len(values) != len(columns):
        profile.malformed_row_count += 1
        return
    row = dict(zip(columns, values, strict=True))
    _count_empty_values(profile, row)
    _track_reference_date(profile, row["DT_COMPTC"])
    _track_fund_type(profile, row)
    _track_key(profile, accumulator, row)


def _is_valid_utf8(raw_line: bytes) -> bool:
    try:
        raw_line.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _count_empty_values(profile: CsvMemberProfile, row: dict[str, str]) -> None:
    for column, value in row.items():
        if not value.strip():
            profile.empty_values_by_column[column] += 1


def _track_reference_date(profile: CsvMemberProfile, reference_date: str) -> None:
    # Datas ISO (AAAA-MM-DD) ordenam corretamente como texto.
    if profile.min_reference_date is None or reference_date < profile.min_reference_date:
        profile.min_reference_date = reference_date
    if profile.max_reference_date is None or reference_date > profile.max_reference_date:
        profile.max_reference_date = reference_date


def _track_fund_type(profile: CsvMemberProfile, row: dict[str, str]) -> None:
    fund_type = next((row[column] for column in FUND_TYPE_COLUMNS if column in row), None)
    profile.rows_by_fund_type[fund_type or "(sem tipo)"] += 1


def _track_key(
    profile: CsvMemberProfile, accumulator: _KeyAccumulator, row: dict[str, str]
) -> None:
    cnpj = normalize_cnpj(row[cnpj_column(profile.layout)])
    if not has_valid_check_digits(cnpj):
        profile.invalid_cnpj_count += 1
    subclass_name = subclass_column(profile.layout)
    subclass_id = row[subclass_name].strip() if subclass_name else ""
    accumulator.add((cnpj, subclass_id, row["DT_COMPTC"]))


def iter_landing_archives(landing_directory: Path, source_names: tuple[str, ...]) -> Iterator[Path]:
    for source_name in source_names:
        yield from sorted((landing_directory / source_name).glob("*/*.zip"))
