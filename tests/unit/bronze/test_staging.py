from pathlib import Path

import pytest

from finflow.bronze import staging
from finflow.bronze.staging import (
    QuarantineReason,
    competence_of_member,
    stage_archive,
)
from finflow.common.errors import CorruptedArchiveError, InsufficientDiskSpaceError
from finflow.contracts.fund_daily_layouts import FundDailyLayout
from tests.bronze_fixtures import (
    UNKNOWN_HEADER_FIXTURE,
    V0_FIXTURE,
    V1_FIXTURE,
    V2_FIXTURE,
    build_zip,
    expected_data_rows,
    fixture_bytes,
    manifest_entry,
    truncate_file,
)


@pytest.mark.parametrize("fixture_name", [V0_FIXTURE, V1_FIXTURE, V2_FIXTURE])
def test_detects_layout_and_counts_every_data_line_br_lay_01(
    tmp_path: Path, fixture_name: str
) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {fixture_name: fixture_bytes(fixture_name)})

    staged_archive = stage_archive(archive_path, tmp_path / "staging", "2020")

    (staged_csv,) = staged_archive.staged_csvs
    assert staged_csv.layout == FundDailyLayout(manifest_entry(fixture_name)["expected_layout"])
    assert staged_csv.row_count == expected_data_rows(fixture_name)


def test_each_csv_in_the_same_zip_gets_its_own_layout_br_lay_05(tmp_path: Path) -> None:
    archive_path = build_zip(
        tmp_path / "inf_diario_fi_2020.zip",
        {V1_FIXTURE: fixture_bytes(V1_FIXTURE), V0_FIXTURE: fixture_bytes(V0_FIXTURE)},
    )

    staged_archive = stage_archive(archive_path, tmp_path / "staging", "2020")

    layouts_by_member = {csv.member_name: csv.layout for csv in staged_archive.staged_csvs}
    assert layouts_by_member == {
        V0_FIXTURE: FundDailyLayout.V0_HISTORY,
        V1_FIXTURE: FundDailyLayout.V1_FUND,
    }
    competences = [csv.competence for csv in staged_archive.staged_csvs]
    assert competences == ["2020-03", "2020-04"]


def test_staged_lines_keep_physical_line_number_and_raw_content(tmp_path: Path) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)})

    (staged_csv,) = stage_archive(archive_path, tmp_path / "staging", "2023-12").staged_csvs

    staged_lines = staged_csv.staging_path.read_text(encoding="utf-8").split("\n")
    original_lines = fixture_bytes(V2_FIXTURE).decode("latin-1").split("\r\n")
    assert staged_lines[0] == f"2\t{original_lines[1]}"
    assert staged_lines[-2] == f"6\t{original_lines[5]}"
    assert staged_lines[-1] == ""


def test_latin1_bytes_are_transcoded_not_lost_br_lay_04(tmp_path: Path) -> None:
    header = fixture_bytes(V1_FIXTURE).split(b"\r\n")[0]
    line_with_accent = b"FUNDO A\xc7\xc3O;00.017.024/0001-53;2020-04-01;1;1;1;0;0;1"
    archive_path = build_zip(
        tmp_path / "version.zip", {V1_FIXTURE: header + b"\r\n" + line_with_accent + b"\r\n"}
    )

    (staged_csv,) = stage_archive(archive_path, tmp_path / "staging", "2020-04").staged_csvs

    assert "FUNDO AÇÃO;" in staged_csv.staging_path.read_text(encoding="utf-8")


def test_unknown_header_quarantines_only_that_csv_br_lay_01(tmp_path: Path) -> None:
    archive_path = build_zip(
        tmp_path / "version.zip",
        {
            "inf_diario_fi_202401.csv": fixture_bytes(UNKNOWN_HEADER_FIXTURE),
            V2_FIXTURE: fixture_bytes(V2_FIXTURE),
        },
    )

    staged_archive = stage_archive(archive_path, tmp_path / "staging", "2024-01")

    (quarantined_csv,) = staged_archive.quarantined_csvs
    assert quarantined_csv.reason is QuarantineReason.UNKNOWN_LAYOUT
    assert quarantined_csv.row_count == expected_data_rows(UNKNOWN_HEADER_FIXTURE)
    # A mensagem só mostra nomes de contrato; a coluna nova vira marcador (BR-LGPD-03).
    assert "11 colunas" in quarantined_csv.detail
    assert "VL_NOVO" not in quarantined_csv.detail
    assert [csv.member_name for csv in staged_archive.staged_csvs] == [V2_FIXTURE]


def test_empty_csv_is_quarantined(tmp_path: Path) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {"inf_diario_fi_202401.csv": b""})

    (quarantined_csv,) = stage_archive(archive_path, tmp_path / "staging", "x").quarantined_csvs

    assert quarantined_csv.reason is QuarantineReason.EMPTY_FILE


def test_truncated_zip_raises_corrupted_archive(tmp_path: Path) -> None:
    archive_path = truncate_file(
        build_zip(tmp_path / "version.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)})
    )

    with pytest.raises(CorruptedArchiveError):
        stage_archive(archive_path, tmp_path / "staging", "2023-12")


def test_zip_without_csv_raises_corrupted_archive(tmp_path: Path) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {"leia-me.txt": b"sem dados"})

    with pytest.raises(CorruptedArchiveError, match="nenhum CSV"):
        stage_archive(archive_path, tmp_path / "staging", "2023-12")


def test_non_csv_members_are_reported_as_ignored(tmp_path: Path) -> None:
    archive_path = build_zip(
        tmp_path / "version.zip",
        {V2_FIXTURE: fixture_bytes(V2_FIXTURE), "leia-me.txt": b"sem dados"},
    )

    staged_archive = stage_archive(archive_path, tmp_path / "staging", "2023-12")

    assert staged_archive.ignored_members == ("leia-me.txt",)


@pytest.mark.parametrize(
    ("member_name", "expected_competence"),
    [
        ("inf_diario_fi_202003.csv", "2020-03"),
        ("HIST/inf_diario_fi_201912.CSV", "2019-12"),
        ("outro_arquivo.csv", "2020"),
    ],
)
def test_competence_comes_from_monthly_member_name(
    member_name: str, expected_competence: str
) -> None:
    assert competence_of_member(member_name, "2020") == expected_competence


def test_not_enough_disk_space_fails_before_writing_anything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)})
    staging_directory = tmp_path / "staging"
    monkeypatch.setattr(staging, "free_bytes_at", lambda directory: 0)

    with pytest.raises(InsufficientDiskSpaceError) as error_info:
        stage_archive(archive_path, staging_directory, "2023-12")

    uncompressed_bytes = len(fixture_bytes(V2_FIXTURE))
    assert error_info.value.required_bytes > uncompressed_bytes
    assert error_info.value.free_bytes == 0
    assert "version.zip" in str(error_info.value)
    assert not any(staging_directory.iterdir())


def test_required_space_counts_the_csvs_plus_margin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive_path = build_zip(tmp_path / "version.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)})
    uncompressed_bytes = len(fixture_bytes(V2_FIXTURE))
    required_bytes = (
        int(uncompressed_bytes * staging.STAGING_SIZE_OVERHEAD_RATIO)
        + staging.FREE_SPACE_SAFETY_MARGIN_BYTES
    )

    monkeypatch.setattr(staging, "free_bytes_at", lambda directory: required_bytes)
    assert stage_archive(archive_path, tmp_path / "enough", "2023-12").staged_csvs

    monkeypatch.setattr(staging, "free_bytes_at", lambda directory: required_bytes - 1)
    with pytest.raises(InsufficientDiskSpaceError):
        stage_archive(archive_path, tmp_path / "short", "2023-12")
