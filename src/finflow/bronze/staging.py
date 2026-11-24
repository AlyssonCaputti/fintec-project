"""Descompacta cada CSV do ZIP para um arquivo de staging com as linhas numeradas.

O Spark não lê CSV de dentro de ZIP. Em vez de carregar o arquivo em memória, descompacto
em streaming, uma linha por vez, e o Spark lê o resultado como texto puro (ADR-0004).
"""

import io
import re
import shutil
import zipfile
import zlib
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import IO

from finflow.common.errors import (
    CorruptedArchiveError,
    InsufficientDiskSpaceError,
    UnknownLayoutError,
)
from finflow.contracts.fund_daily_layouts import SOURCE_ENCODING, FundDailyLayout, detect_layout

CSV_SUFFIX = ".csv"
STAGING_ENCODING = "utf-8"
STAGING_LINE_SEPARATOR = "\n"
# A linha original nunca contém \n, então ele separa com segurança o número da linha do conteúdo.
STAGING_FIELD_SEPARATOR = "\t"
# O cabeçalho é a linha 1; o número guardado é a linha física no CSV, para achar o original.
FIRST_DATA_LINE_NUMBER = 2
MONTHLY_MEMBER_PATTERN = re.compile(r"inf_diario_fi_(\d{4})(\d{2})\.csv$", re.IGNORECASE)
ARCHIVE_READ_ERRORS = (zipfile.BadZipFile, zlib.error, EOFError)
# A staging acrescenta número da linha e tab a cada linha (~6% em linhas de ~100 bytes).
STAGING_SIZE_OVERHEAD_RATIO = 1.15
# Folga para o Spark e o Delta escreverem enquanto a staging existe; o aceite da Fase 2
# terminou com 48 MB livres no WSL.
FREE_SPACE_SAFETY_MARGIN_BYTES = 64 * 1024 * 1024


class QuarantineReason(StrEnum):
    UNKNOWN_LAYOUT = "UNKNOWN_LAYOUT"
    EMPTY_FILE = "EMPTY_FILE"


@dataclass(frozen=True)
class StagedCsv:
    member_name: str
    competence: str
    layout: FundDailyLayout
    row_count: int
    staging_path: Path


@dataclass(frozen=True)
class QuarantinedCsv:
    member_name: str
    competence: str
    reason: QuarantineReason
    row_count: int
    detail: str


@dataclass(frozen=True)
class StagedArchive:
    staged_csvs: tuple[StagedCsv, ...]
    quarantined_csvs: tuple[QuarantinedCsv, ...]
    ignored_members: tuple[str, ...]


def competence_of_member(member_name: str, fallback_competence: str) -> str:
    """O ZIP anual traz um CSV por mês; cada um vai para a partição do seu mês."""
    match = MONTHLY_MEMBER_PATTERN.search(member_name)
    if match is None:
        return fallback_competence
    year, month = match.groups()
    return f"{year}-{month}"


def stage_archive(
    archive_path: Path, staging_directory: Path, fallback_competence: str
) -> StagedArchive:
    """Detecta o layout de cada CSV isoladamente: um ZIP pode misturar layouts (BR-LAY-05)."""
    staging_directory.mkdir(parents=True, exist_ok=True)
    try:
        with zipfile.ZipFile(archive_path) as archive:
            # Entradas de diretório ("HIST/") não são arquivos; não merecem alerta de ignorado.
            member_names = sorted(name for name in archive.namelist() if not name.endswith("/"))
            csv_member_names = [name for name in member_names if _is_csv(name)]
            if not csv_member_names:
                raise CorruptedArchiveError(archive_path.name, "nenhum CSV dentro do ZIP")
            _ensure_staging_space(archive, csv_member_names, staging_directory, archive_path.name)
            outcomes = [
                _stage_member(
                    archive, member_name, staging_directory, member_index, fallback_competence
                )
                for member_index, member_name in enumerate(csv_member_names)
            ]
    except ARCHIVE_READ_ERRORS as error:
        raise CorruptedArchiveError(archive_path.name, str(error)) from error
    return StagedArchive(
        staged_csvs=tuple(outcome for outcome in outcomes if isinstance(outcome, StagedCsv)),
        quarantined_csvs=tuple(
            outcome for outcome in outcomes if isinstance(outcome, QuarantinedCsv)
        ),
        ignored_members=tuple(name for name in member_names if not _is_csv(name)),
    )


def free_bytes_at(directory: Path) -> int:
    return shutil.disk_usage(directory).free


def _ensure_staging_space(
    archive: zipfile.ZipFile,
    csv_member_names: list[str],
    staging_directory: Path,
    archive_name: str,
) -> None:
    """Confere o espaço antes de descompactar: o anual de 2020 ocupa ~422 MB na staging."""
    uncompressed_bytes = sum(archive.getinfo(name).file_size for name in csv_member_names)
    required_bytes = int(uncompressed_bytes * STAGING_SIZE_OVERHEAD_RATIO)
    required_bytes += FREE_SPACE_SAFETY_MARGIN_BYTES
    free_bytes = free_bytes_at(staging_directory)
    if free_bytes < required_bytes:
        raise InsufficientDiskSpaceError(archive_name, required_bytes, free_bytes)


def _is_csv(member_name: str) -> bool:
    return member_name.lower().endswith(CSV_SUFFIX)


def _stage_member(
    archive: zipfile.ZipFile,
    member_name: str,
    staging_directory: Path,
    member_index: int,
    fallback_competence: str,
) -> StagedCsv | QuarantinedCsv:
    competence = competence_of_member(member_name, fallback_competence)
    with archive.open(member_name) as member_file:
        # Quebro só em LF, como a leitura binária do profiling; um CR solto fica dentro da linha.
        member_text = io.TextIOWrapper(member_file, encoding=SOURCE_ENCODING, newline="\n")
        header_line = member_text.readline()
        if not header_line:
            return QuarantinedCsv(
                member_name, competence, QuarantineReason.EMPTY_FILE, 0, "CSV vazio"
            )
        try:
            layout = detect_layout(header_line)
        except UnknownLayoutError as error:
            remaining_row_count = sum(1 for _ in member_text)
            return QuarantinedCsv(
                member_name,
                competence,
                QuarantineReason.UNKNOWN_LAYOUT,
                remaining_row_count,
                str(error),
            )
        staging_path = staging_directory / f"member-{member_index:04d}.txt"
        row_count = _write_numbered_lines(member_text, staging_path)
    return StagedCsv(member_name, competence, layout, row_count, staging_path)


def _write_numbered_lines(member_text: IO[str], staging_path: Path) -> int:
    row_count = 0
    with staging_path.open(
        "w", encoding=STAGING_ENCODING, newline=STAGING_LINE_SEPARATOR
    ) as staging_file:
        for line_number, source_line in enumerate(member_text, start=FIRST_DATA_LINE_NUMBER):
            raw_line = source_line.removesuffix("\n").removesuffix("\r")
            staging_file.write(
                f"{line_number}{STAGING_FIELD_SEPARATOR}{raw_line}{STAGING_LINE_SEPARATOR}"
            )
            row_count += 1
    return row_count
