import os
import stat
from pathlib import Path

import pytest

from finflow.common.errors import StepLockNotHeldError
from finflow.extract import landing_zone as landing_zone_module
from finflow.extract.competence import YearMonth
from finflow.extract.landing_zone import (
    RESTRICTED_DIRECTORY_MODE,
    LandingZone,
    should_restrict_directory,
)
from finflow.extract.sources import (
    SourceFile,
    SourceName,
    fund_daily_report_file,
    registry_snapshot_files,
)
from finflow.ops.step_lock import StepLock
from tests.fakes import sha256_of

SOURCE_FILE = fund_daily_report_file(YearMonth(2026, 10))


def test_promote_moves_file_to_content_addressed_path(tmp_path: Path) -> None:
    landing_zone = LandingZone(tmp_path)
    temporary_path = landing_zone.new_temporary_path()
    temporary_path.write_bytes(b"conteudo")

    relative_path = landing_zone.promote(temporary_path, SOURCE_FILE, "abc123")

    assert relative_path == "fund_daily_report/2026-10/abc123.zip"
    assert (tmp_path / relative_path).read_bytes() == b"conteudo"
    assert not temporary_path.exists()


def test_br_src_03_intact_existing_version_is_kept(tmp_path: Path) -> None:
    landing_zone = LandingZone(tmp_path)
    content = b"original"
    first_temporary_path = landing_zone.new_temporary_path()
    first_temporary_path.write_bytes(content)
    relative_path = landing_zone.promote(first_temporary_path, SOURCE_FILE, sha256_of(content))
    original_modification_time = (tmp_path / relative_path).stat().st_mtime_ns
    second_temporary_path = landing_zone.new_temporary_path()
    second_temporary_path.write_bytes(content)

    landing_zone.promote(second_temporary_path, SOURCE_FILE, sha256_of(content))

    assert (tmp_path / relative_path).stat().st_mtime_ns == original_modification_time
    assert not second_temporary_path.exists()


def test_br_src_03_corrupted_existing_version_is_replaced(tmp_path: Path) -> None:
    landing_zone = LandingZone(tmp_path)
    content = b"conteudo completo"
    relative_path = landing_zone.relative_path_for(SOURCE_FILE, sha256_of(content))
    (tmp_path / relative_path).parent.mkdir(parents=True)
    (tmp_path / relative_path).write_bytes(b"conteudo")
    temporary_path = landing_zone.new_temporary_path()
    temporary_path.write_bytes(content)

    landing_zone.promote(temporary_path, SOURCE_FILE, sha256_of(content))

    assert (tmp_path / relative_path).read_bytes() == content


def test_abandoned_partial_downloads_are_discarded(tmp_path: Path) -> None:
    landing_zone = LandingZone(tmp_path)
    landing_zone.new_temporary_path().write_bytes(b"parcial")
    landing_zone.new_temporary_path().write_bytes(b"parcial")

    with StepLock(tmp_path / "locks", "extract") as extraction_lock:
        discarded_files = landing_zone.discard_abandoned_downloads(extraction_lock)

    assert discarded_files == 2
    assert not any((tmp_path / ".incoming").iterdir())


def test_partial_downloads_are_kept_without_the_extraction_lock_br_run_04(
    tmp_path: Path,
) -> None:
    landing_zone = LandingZone(tmp_path)
    download_in_progress = landing_zone.new_temporary_path()
    download_in_progress.write_bytes(b"parcial")

    with pytest.raises(StepLockNotHeldError):
        landing_zone.discard_abandoned_downloads(StepLock(tmp_path / "locks", "extract"))

    assert download_in_progress.exists()


REGISTRY_FILE = registry_snapshot_files()[0]


@pytest.mark.parametrize(
    ("source", "operating_system_name", "expected"),
    [
        (SourceName.FUND_REGISTRY, "posix", True),
        (SourceName.LEGACY_FUND_REGISTRY, "posix", True),
        (SourceName.LEGACY_FUND_REGISTRY_HISTORY, "posix", True),
        (SourceName.FUND_DAILY_REPORT, "posix", False),
        (SourceName.CDI_DAILY_RATE, "posix", False),
        (SourceName.FUND_REGISTRY, "nt", False),
    ],
)
def test_only_personal_data_directories_are_restricted_where_chmod_applies(
    source: SourceName, operating_system_name: str, expected: bool
) -> None:
    assert should_restrict_directory(source, operating_system_name) is expected


def promote_sample(landing_zone: LandingZone, source_file: SourceFile) -> Path:
    content = b"cadastro"
    temporary_path = landing_zone.new_temporary_path()
    temporary_path.write_bytes(content)
    return Path(landing_zone.promote(temporary_path, source_file, sha256_of(content)))


def test_registry_directories_receive_the_restricted_mode_adr_0006(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    changed_modes: dict[Path, int] = {}
    monkeypatch.setattr(landing_zone_module, "should_restrict_directory", lambda source: True)
    monkeypatch.setattr(Path, "chmod", lambda path, mode: changed_modes.update({path: mode}))

    relative_path = promote_sample(LandingZone(tmp_path), REGISTRY_FILE)

    assert changed_modes == {
        tmp_path / REGISTRY_FILE.source.value: RESTRICTED_DIRECTORY_MODE,
        (tmp_path / relative_path).parent: RESTRICTED_DIRECTORY_MODE,
    }


@pytest.mark.skipif(os.name != "posix", reason="bits de permissão do chmod só valem no POSIX")
def test_registry_directories_are_private_on_posix_adr_0006(tmp_path: Path) -> None:
    relative_path = promote_sample(LandingZone(tmp_path), REGISTRY_FILE)

    for directory in (tmp_path / REGISTRY_FILE.source.value, (tmp_path / relative_path).parent):
        assert stat.S_IMODE(directory.stat().st_mode) == RESTRICTED_DIRECTORY_MODE
    daily_directory = (tmp_path / promote_sample(LandingZone(tmp_path), SOURCE_FILE)).parent
    assert stat.S_IMODE(daily_directory.stat().st_mode) != RESTRICTED_DIRECTORY_MODE
