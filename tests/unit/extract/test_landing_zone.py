from pathlib import Path

from finflow.extract.competence import YearMonth
from finflow.extract.landing_zone import LandingZone
from finflow.extract.sources import fund_daily_report_file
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

    discarded_files = landing_zone.discard_abandoned_downloads()

    assert discarded_files == 2
    assert not any((tmp_path / ".incoming").iterdir())
