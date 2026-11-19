import os
import zipfile
from datetime import date
from pathlib import Path

import pytest

from finflow.contracts.registry_layouts import (
    LEGACY_FUND,
    RCVM175_CLASS,
    RCVM175_FUND,
    RCVM175_SUBCLASS,
    RegistryLayout,
)
from finflow.profiling.registry_profiler import (
    HierarchyCheck,
    RegistryMemberProfile,
    check_hierarchy,
    iter_latest_snapshots,
    profile_registry_file,
)
from finflow.profiling.registry_report import render_registry_report

# Valores obviamente fictícios: o CPF é o exemplo clássico de documentação e o nome é inventado.
SYNTHETIC_CPF = "123.456.789-09"
SYNTHETIC_PERSON_NAME = "Pessoa Ficticia da Silva"
VALID_CNPJ = "00017024000153"
OTHER_VALID_CNPJ = "00332266000131"
INVALID_CNPJ = "00017024000154"
REGISTRY_SHA256 = "a" * 64
ONE_SECOND_IN_NANOSECONDS = 1_000_000_000


def build_csv(layout: RegistryLayout, rows: list[dict[str, str]]) -> str:
    lines = [";".join(layout.columns)]
    lines += [";".join(row.get(column, "") for column in layout.columns) for row in rows]
    return "\r\n".join(lines) + "\r\n"


FUND_ROWS = [
    {
        "ID_Registro_Fundo": "101",
        "CNPJ_Fundo": VALID_CNPJ,
        "Situacao": "Em Funcionamento Normal",
        "Tipo_Pessoa_Gestor": "PJ",
        "CPF_CNPJ_Gestor": OTHER_VALID_CNPJ,
    },
    {
        "ID_Registro_Fundo": "102",
        "CNPJ_Fundo": OTHER_VALID_CNPJ,
        "Situacao": "Cancelado",
        "Diretor": SYNTHETIC_PERSON_NAME,
        "Tipo_Pessoa_Gestor": "PF",
        "CPF_CNPJ_Gestor": SYNTHETIC_CPF,
        "Gestor": SYNTHETIC_PERSON_NAME,
    },
    # Documento deslocado para a coluna de tipo de pessoa, como num arquivo corrompido.
    {"ID_Registro_Fundo": "103", "CNPJ_Fundo": INVALID_CNPJ, "Tipo_Pessoa_Gestor": SYNTHETIC_CPF},
    {"ID_Registro_Fundo": "101", "CNPJ_Fundo": VALID_CNPJ, "Situacao": "Em Funcionamento Normal"},
]
CLASS_ROWS = [
    {"ID_Registro_Fundo": "101", "ID_Registro_Classe": "201", "CNPJ_Classe": VALID_CNPJ},
    {"ID_Registro_Fundo": "999", "ID_Registro_Classe": "202", "CNPJ_Classe": OTHER_VALID_CNPJ},
    {"ID_Registro_Fundo": "101", "ID_Registro_Classe": "203"},
]
SUBCLASS_ROWS = [
    {"ID_Registro_Classe": "201", "ID_Subclasse": "301", "Situacao": "Em Funcionamento Normal"},
    {"ID_Registro_Classe": "888", "ID_Subclasse": "302", "Situacao": "Em Funcionamento Normal"},
]


@pytest.fixture
def registry_archive(tmp_path: Path) -> Path:
    archive_path = tmp_path / f"{REGISTRY_SHA256}.zip"
    members = {
        "registro_fundo.csv": build_csv(RCVM175_FUND, FUND_ROWS) + "linha;quebrada\r\n",
        "registro_classe.csv": build_csv(RCVM175_CLASS, CLASS_ROWS),
        "registro_subclasse.csv": build_csv(RCVM175_SUBCLASS, SUBCLASS_ROWS),
    }
    with zipfile.ZipFile(archive_path, "w") as archive:
        for member_name, content in members.items():
            archive.writestr(member_name, content.encode("latin-1"))
    return archive_path


def profiles_by_member(archive_path: Path) -> dict[str, RegistryMemberProfile]:
    profiles = profile_registry_file(archive_path, "registro_fundo_classe.zip")
    return {profile.member_name: profile for profile in profiles}


def test_br_lay_01_profiles_each_rcvm175_csv_with_its_layout(registry_archive: Path) -> None:
    profiles = profiles_by_member(registry_archive)

    assert profiles["registro_fundo.csv"].layout is RCVM175_FUND
    assert profiles["registro_classe.csv"].layout is RCVM175_CLASS
    assert profiles["registro_subclasse.csv"].layout is RCVM175_SUBCLASS
    assert profiles["registro_fundo.csv"].source_sha256 == REGISTRY_SHA256


def test_br_key_02_counts_rows_keys_and_invalid_cnpj(registry_archive: Path) -> None:
    fund_profile = profiles_by_member(registry_archive)["registro_fundo.csv"]

    assert fund_profile.row_count == 5
    assert fund_profile.malformed_row_count == 1
    assert fund_profile.distinct_key_count == 3
    assert fund_profile.duplicate_key_count == 1
    assert fund_profile.identical_duplicate_count == 0
    assert fund_profile.distinct_cnpj_count == 3
    assert fund_profile.invalid_cnpj_count == 1
    assert fund_profile.masked_cnpj_count == 0


def test_br_key_04_names_columns_that_change_between_rows_of_the_same_key(
    registry_archive: Path,
) -> None:
    fund_profile = profiles_by_member(registry_archive)["registro_fundo.csv"]

    assert fund_profile.columns_differing_in_duplicates == {
        "Tipo_Pessoa_Gestor": 1,
        "CPF_CNPJ_Gestor": 1,
    }


def test_br_key_04_identical_repeated_row_is_counted_apart(tmp_path: Path) -> None:
    repeated_row = {"ID_Registro_Classe": "201", "ID_Subclasse": "301"}
    csv_path = tmp_path / f"{'d' * 64}.csv"
    csv_path.write_bytes(build_csv(RCVM175_SUBCLASS, [repeated_row, repeated_row]).encode())

    (profile,) = profile_registry_file(csv_path, "registro_subclasse.csv")

    assert profile.duplicate_key_count == profile.identical_duplicate_count == 1
    assert not profile.columns_differing_in_duplicates


def test_counts_situation_and_empty_values(registry_archive: Path) -> None:
    fund_profile = profiles_by_member(registry_archive)["registro_fundo.csv"]

    assert fund_profile.rows_by_situation["Em Funcionamento Normal"] == 2
    assert fund_profile.rows_by_situation["(vazio)"] == 1
    assert fund_profile.empty_values_by_column["Gestor"] == 3


def test_br_lgpd_01_counts_pf_managers_by_person_type_only(registry_archive: Path) -> None:
    fund_profile = profiles_by_member(registry_archive)["registro_fundo.csv"]

    assert fund_profile.rows_by_manager_person_type == {
        "PF": 1,
        "PJ": 1,
        "(outro)": 1,
        "(vazio)": 1,
    }


def test_registry_hierarchy_finds_orphan_classes_and_subclasses(registry_archive: Path) -> None:
    checks = check_hierarchy(profiles_by_member(registry_archive).values())

    assert sorted(checks, key=lambda check: check.child_member) == [
        HierarchyCheck("registro_classe.csv", "registro_fundo.csv", 3, 1, 1, 2),
        HierarchyCheck("registro_subclasse.csv", "registro_classe.csv", 2, 1, 1, 2),
    ]


def test_br_lgpd_03_report_never_contains_cpf_or_person_name(registry_archive: Path) -> None:
    profiles = list(profiles_by_member(registry_archive).values())

    report = render_registry_report(profiles, check_hierarchy(profiles), date(2026, 11, 29))

    assert SYNTHETIC_CPF not in report
    assert SYNTHETIC_CPF.replace(".", "").replace("-", "") not in report
    assert SYNTHETIC_PERSON_NAME not in report
    assert "| `registro_fundo_classe.zip` | `registro_fundo.csv` | RCVM175_FUND | 5 |" in report
    assert "`registro_fundo_classe.zip`: `aaaaaaaaaaaa`" in report
    assert "- PF: 1" in report
    assert "`registro_fundo.csv` (chave: ID_Registro_Fundo):" in report


def test_br_key_01_profiles_plain_csv_with_masked_cnpj(tmp_path: Path) -> None:
    legacy_rows = [
        {"TP_FUNDO": "FI", "CNPJ_FUNDO": "00.017.024/0001-53", "SIT": "CANCELADA"},
        {"TP_FUNDO": "FIDC", "CNPJ_FUNDO": "00.017.024/0001-53", "SIT": "EM FUNCIONAMENTO NORMAL"},
        {"TP_FUNDO": "FI", "CNPJ_FUNDO": "00.017.024/0001-53", "SIT": "CANCELADA"},
    ]
    csv_path = tmp_path / f"{'b' * 64}.csv"
    csv_path.write_bytes(build_csv(LEGACY_FUND, legacy_rows).encode("latin-1"))

    (profile,) = profile_registry_file(csv_path, "cad_fi.csv")

    assert profile.member_name == "cad_fi.csv"
    assert profile.layout is LEGACY_FUND
    assert profile.masked_cnpj_count == 3
    assert profile.distinct_cnpj_count == 1
    assert profile.duplicate_key_count == 1
    assert check_hierarchy([profile]) == []


@pytest.mark.parametrize(
    ("content", "expected_reason"),
    [(b"", "vazio"), (b"COLUNA_NOVA;OUTRA\r\n1;2\r\n", "layout desconhecido")],
)
def test_br_lay_01_unreadable_registry_csv_is_reported(
    tmp_path: Path, content: bytes, expected_reason: str
) -> None:
    csv_path = tmp_path / f"{'c' * 64}.csv"
    csv_path.write_bytes(content)

    (profile,) = profile_registry_file(csv_path, "cad_fi.csv")
    report = render_registry_report([profile], [], date(2026, 11, 29))

    assert profile.layout is None
    assert expected_reason in profile.unreadable_reason
    assert "ILEGÍVEL" in report


def test_br_scd_01_picks_only_the_latest_snapshot_of_each_source(tmp_path: Path) -> None:
    snapshot_directory = tmp_path / "legacy_fund_registry" / "snapshot"
    snapshot_directory.mkdir(parents=True)
    older_snapshot = snapshot_directory / f"{'1' * 64}.csv"
    newer_snapshot = snapshot_directory / f"{'2' * 64}.csv"
    older_snapshot.write_text("antigo", encoding="utf-8")
    newer_snapshot.write_text("novo", encoding="utf-8")
    older_mtime_ns = newer_snapshot.stat().st_mtime_ns - ONE_SECOND_IN_NANOSECONDS
    os.utime(older_snapshot, ns=(older_mtime_ns, older_mtime_ns))

    snapshots = list(
        iter_latest_snapshots(
            tmp_path, [("legacy_fund_registry", "cad_fi.csv"), ("fund_registry", "x.zip")]
        )
    )

    assert snapshots == [(newer_snapshot, "cad_fi.csv")]
