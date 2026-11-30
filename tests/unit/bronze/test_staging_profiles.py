"""Staging do cadastro e do CDI: layouts por família, partição da versão e itens do SGS."""

import zipfile
from pathlib import Path

import pytest

from finflow.bronze.source_profiles import (
    CDI_PROFILE,
    FUND_REGISTRY_PROFILE,
    LEGACY_FUND_REGISTRY_HISTORY_PROFILE,
    LEGACY_FUND_REGISTRY_PROFILE,
)
from finflow.bronze.staging import QuarantineReason, stage_source_file
from finflow.common.errors import CorruptedArchiveError
from finflow.contracts.registry_layouts import (
    LEGACY_FUND,
    RCVM175_CLASS,
    RCVM175_FUND,
    RCVM175_SUBCLASS,
    REGISTRY_LAYOUTS,
)

SNAPSHOT_DATE = "2026-11-28"


def _csv(layout_columns: tuple[str, ...], *rows: str) -> bytes:
    return "\r\n".join([";".join(layout_columns), *rows, ""]).encode("latin-1")


def _zip(path: Path, members: dict[str, bytes]) -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return path


def test_registry_zip_gives_each_csv_its_layout_and_the_snapshot_partition_br_lay_05(
    tmp_path: Path,
) -> None:
    archive_path = _zip(
        tmp_path / "registry.zip",
        {
            "registro_fundo.csv": _csv(RCVM175_FUND.columns, "1;2", "3;4"),
            "registro_classe.csv": _csv(RCVM175_CLASS.columns, "5;6"),
            "registro_subclasse.csv": _csv(RCVM175_SUBCLASS.columns),
        },
    )

    staged = stage_source_file(FUND_REGISTRY_PROFILE, archive_path, tmp_path / "s", SNAPSHOT_DATE)

    by_member = {csv.member_name: csv for csv in staged.staged_csvs}
    assert {member: csv.layout for member, csv in by_member.items()} == {
        "registro_fundo.csv": "RCVM175_FUND",
        "registro_classe.csv": "RCVM175_CLASS",
        "registro_subclasse.csv": "RCVM175_SUBCLASS",
    }
    assert {csv.competence for csv in staged.staged_csvs} == {SNAPSHOT_DATE}
    assert by_member["registro_fundo.csv"].row_count == 2
    assert by_member["registro_subclasse.csv"].row_count == 0
    assert by_member["registro_fundo.csv"].columns == RCVM175_FUND.columns


def test_csv_of_another_family_inside_the_registry_zip_is_quarantined_br_lay_01(
    tmp_path: Path,
) -> None:
    archive_path = _zip(
        tmp_path / "registry.zip",
        {"cad_fi.csv": _csv(LEGACY_FUND.columns, "a;b")},
    )

    staged = stage_source_file(FUND_REGISTRY_PROFILE, archive_path, tmp_path / "s", SNAPSHOT_DATE)

    assert staged.staged_csvs == ()
    (quarantined,) = staged.quarantined_csvs
    assert quarantined.reason is QuarantineReason.UNKNOWN_LAYOUT
    assert quarantined.row_count == 1


def test_plain_legacy_registry_csv_becomes_a_single_member(tmp_path: Path) -> None:
    csv_path = tmp_path / "version.csv"
    csv_path.write_bytes(_csv(LEGACY_FUND.columns, "x;y", "z;w"))

    staged = stage_source_file(
        LEGACY_FUND_REGISTRY_PROFILE, csv_path, tmp_path / "s", SNAPSHOT_DATE
    )

    (staged_csv,) = staged.staged_csvs
    assert staged_csv.member_name == "cad_fi.csv"
    assert staged_csv.layout == "LEGACY_FUND"
    assert staged_csv.row_count == 2
    lines = staged_csv.staging_path.read_text(encoding="utf-8").split("\n")
    assert lines[0].startswith("2\tx;y")


def test_every_history_layout_is_recognised_in_the_history_zip(tmp_path: Path) -> None:
    history_layouts = [layout for layout in REGISTRY_LAYOUTS if layout.name.startswith("LEGACY_H")]
    archive_path = _zip(
        tmp_path / "hist.zip",
        {f"cad_fi_hist_{layout.name}.csv": _csv(layout.columns, "1") for layout in history_layouts},
    )

    staged = stage_source_file(
        LEGACY_FUND_REGISTRY_HISTORY_PROFILE, archive_path, tmp_path / "s", SNAPSHOT_DATE
    )

    assert {csv.layout for csv in staged.staged_csvs} == {layout.name for layout in history_layouts}
    assert staged.quarantined_csvs == ()


def test_sgs_response_becomes_one_numbered_line_per_item(tmp_path: Path) -> None:
    json_path = tmp_path / "version.json"
    json_path.write_text(
        '[{"data":"01/12/2023","valor":"0.045513"},{"data":"04/12/2023","valor":"0.045513"}]',
        encoding="utf-8",
    )

    staged = stage_source_file(CDI_PROFILE, json_path, tmp_path / "s", "2023-12")

    (staged_csv,) = staged.staged_csvs
    assert (staged_csv.member_name, staged_csv.layout, staged_csv.competence) == (
        "sgs_12.json",
        "SGS_12",
        "2023-12",
    )
    assert staged_csv.row_count == 2
    lines = staged_csv.staging_path.read_text(encoding="utf-8").split("\n")
    assert lines[0] == '2\t{"data": "01/12/2023", "valor": "0.045513"}'
    assert lines[1].startswith("3\t")


def test_sgs_item_that_is_not_an_object_still_gets_a_line_for_the_silver_to_quarantine(
    tmp_path: Path,
) -> None:
    json_path = tmp_path / "version.json"
    json_path.write_text('["01/12/2023;0.04", {"data":"02/12/2023","valor":"x"}]', encoding="utf-8")

    (staged_csv,) = stage_source_file(CDI_PROFILE, json_path, tmp_path / "s", "2023-12").staged_csvs

    assert staged_csv.row_count == 2


def test_sgs_response_without_items_has_zero_rows(tmp_path: Path) -> None:
    json_path = tmp_path / "version.json"
    json_path.write_text("[]", encoding="utf-8")

    (staged_csv,) = stage_source_file(CDI_PROFILE, json_path, tmp_path / "s", "2023-12").staged_csvs

    assert staged_csv.row_count == 0


@pytest.mark.parametrize("content", ['{"erro": "intervalo"}', "<html></html>", ""])
def test_sgs_response_that_is_not_a_list_fails_the_whole_version(
    tmp_path: Path, content: str
) -> None:
    json_path = tmp_path / "version.json"
    json_path.write_text(content, encoding="utf-8")

    with pytest.raises(CorruptedArchiveError):
        stage_source_file(CDI_PROFILE, json_path, tmp_path / "s", "2023-12")
