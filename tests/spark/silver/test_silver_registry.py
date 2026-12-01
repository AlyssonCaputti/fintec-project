"""Silver do cadastro: SCD2 incremental, gestor 1:N, ausência e nenhum dado pessoal gravado."""

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.source_profiles import FUND_REGISTRY_PROFILE
from finflow.common.clock import FixedClock
from finflow.common.errors import SnapshotOrderError
from finflow.contracts.registry_layouts import RCVM175_CLASS, RCVM175_FUND, RCVM175_SUBCLASS
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.silver.registry.snapshots import build_snapshot_versions, select_snapshot_dates
from finflow.silver.registry.specs import FUND_REGISTRY_SPEC
from finflow.silver.registry.transformer import RegistryRunSummary, RegistryTransformer
from tests.bronze_fixtures import publish_archive
from tests.silver_fixtures import zip_bytes

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
PII_KEY = b"k" * 32
FUND_CNPJ = "11.222.333/0001-81"
CLASS_CNPJ = "45.723.174/0001-10"
COMPANY_MANAGER = ("PJ", "98.765.432/0001-98", "Gestora SA")
OTHER_MANAGER = ("PJ", "12.345.678/0001-95", "Outra Gestora")
PERSON_MANAGER = ("PF", "529.982.247-25", "Fulano de Tal")
FIRST_SNAPSHOT = datetime(2026, 11, 10, 15, 0, tzinfo=UTC)
SECOND_SNAPSHOT = datetime(2026, 11, 20, 15, 0, tzinfo=UTC)
OLDER_SNAPSHOT = datetime(2026, 11, 5, 15, 0, tzinfo=UTC)


def _csv(columns: tuple[str, ...], rows: list[dict[str, str]]) -> bytes:
    lines = [";".join(columns)]
    lines += [";".join(row.get(column, "") for column in columns) for row in rows]
    return "\r\n".join([*lines, ""]).encode("latin-1")


def _snapshot_members(
    status: str = "EM FUNCIONAMENTO NORMAL",
    managers: tuple[tuple[str, str, str], ...] = (COMPANY_MANAGER, OTHER_MANAGER),
    with_subclass: bool = True,
) -> dict[str, bytes]:
    funds = [
        {
            "ID_Registro_Fundo": "F1",
            "CNPJ_Fundo": FUND_CNPJ,
            "Tipo_Fundo": "FI",
            "Denominacao_Social": "Fundo Alfa",
            "Situacao": status,
            "Administrador": "Admin SA",
            "Diretor": "Diretor Fulano",
            "Tipo_Pessoa_Gestor": person_type,
            "CPF_CNPJ_Gestor": document,
            "Gestor": name,
        }
        for person_type, document, name in managers
    ]
    classes = [
        {
            "ID_Registro_Fundo": "F1",
            "ID_Registro_Classe": "C1",
            "CNPJ_Classe": CLASS_CNPJ,
            "Tipo_Classe": "Classe de Cotas",
            "Denominacao_Social": "Classe Alfa",
            "Situacao": status,
            "Classificacao_Anbima": "Renda Fixa",
        }
    ]
    subclasses = (
        [
            {
                "ID_Registro_Classe": "C1",
                "ID_Subclasse": "S1",
                "Denominacao_Social": "Subclasse Sênior",
                "Situacao": status,
            }
        ]
        if with_subclass
        else []
    )
    return {
        "registro_fundo.csv": _csv(RCVM175_FUND.columns, funds),
        "registro_classe.csv": _csv(RCVM175_CLASS.columns, classes),
        "registro_subclasse.csv": _csv(RCVM175_SUBCLASS.columns, subclasses),
    }


def _http_date(moment: datetime) -> str:
    return moment.strftime("%a, %d %b %Y %H:%M:%S GMT")


class RegistryEnvironment:
    def __init__(self, spark: Any, root: Path) -> None:
        self.spark = spark
        self.root = root
        self.database_path = root / "ops" / "control.sqlite3"
        self.lakehouse_directory = root / "lakehouse"

    def publish_and_ingest(self, members: dict[str, bytes], published_at: datetime) -> None:
        publish_archive(
            self.database_path,
            self.root / "landing",
            zip_bytes(members, published_at),
            "snapshot",
            "fund_registry",
            _http_date(published_at),
        )
        BronzeIngestor(
            registry=BronzeIngestionRegistry(self.database_path),
            writer=DeltaBronzeWriter(
                self.spark,
                self.lakehouse_directory / "bronze" / "fund_registry",
                FUND_REGISTRY_PROFILE,
            ),
            landing_directory=self.root / "landing",
            staging_directory=self.root / "staging",
            clock=FixedClock(NOW),
            profile=FUND_REGISTRY_PROFILE,
        ).ingest("bronze-run")

    def run_silver(self, run_id: str, full_rebuild: bool = False) -> RegistryRunSummary:
        registry = SilverConsumptionRegistry(self.database_path)
        versions = build_snapshot_versions(registry.ingested_csvs(FUND_REGISTRY_SPEC.sources))
        dates = select_snapshot_dates(
            versions, registry.consumed_members(FUND_REGISTRY_SPEC.entity), full_rebuild
        )
        transformer = RegistryTransformer(
            self.spark, self.lakehouse_directory, registry, FixedClock(NOW), PII_KEY
        )
        return transformer.transform(run_id, FUND_REGISTRY_SPEC, versions, dates, full_rebuild)

    def table(self, name: str) -> Any:
        return self.spark.read.format("delta").load(str(self.lakehouse_directory / "silver" / name))

    def versions(self, level: str) -> list[Any]:
        rows = self.table("fund_registry_scd2").where(f"entity_level = '{level}'").collect()
        return sorted(rows, key=lambda row: row["valid_from"])

    def logical_state(self) -> set[tuple[Any, ...]]:
        state: set[tuple[Any, ...]] = set()
        for name in ("fund_registry_scd2", "fund_manager_scd2"):
            for row in self.table(name).collect():
                values = row.asDict()
                values.pop("_run_id")
                state.add((name, *sorted(values.items(), key=lambda item: item[0])))
        return state


@pytest.fixture
def environment(tmp_path: Path, spark: Any) -> RegistryEnvironment:
    return RegistryEnvironment(spark, tmp_path)


def test_br_scd_06_first_snapshot_opens_one_current_version_per_level_and_manager_links(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)

    summary = environment.run_silver("silver-1")

    assert not summary.has_failures
    (outcome,) = summary.processed_snapshots
    assert outcome.current_registry_versions == 3
    assert outcome.current_manager_links == 6
    (fund,) = environment.versions("FUND")
    assert (fund["valid_from"].isoformat(), fund["valid_to"].isoformat()) == (
        "2026-11-10",
        "9999-12-31",
    )
    assert fund["is_current"] and fund["cnpj"] == "11222333000181"
    (subclass,) = environment.versions("SUBCLASS")
    assert (subclass["cnpj"], subclass["subclass_id"]) == ("45723174000110", "S1")


def test_br_scd_02_changed_status_closes_the_version_the_day_before_the_new_snapshot(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    environment.publish_and_ingest(_snapshot_members(status="CANCELADA"), SECOND_SNAPSHOT)

    environment.run_silver("silver-2")

    closed, current = environment.versions("FUND")
    assert closed["registry_status"] == "EM FUNCIONAMENTO NORMAL"
    assert (closed["valid_to"].isoformat(), closed["is_current"]) == ("2026-11-19", False)
    assert (current["registry_status"], current["is_current"]) == ("CANCELADA", True)


def test_br_scd_03_subclass_missing_from_a_later_snapshot_is_kept_and_flagged(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    environment.publish_and_ingest(_snapshot_members(with_subclass=False), SECOND_SNAPSHOT)

    environment.run_silver("silver-2")

    (subclass,) = environment.versions("SUBCLASS")
    assert subclass["is_current"]
    assert subclass["absent_since"].isoformat() == "2026-11-20"


def test_manager_leaving_a_fund_is_flagged_without_touching_the_other_manager(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    environment.publish_and_ingest(_snapshot_members(managers=(COMPANY_MANAGER,)), SECOND_SNAPSHOT)

    environment.run_silver("silver-2")

    links = environment.table("fund_manager_scd2").where("entity_level = 'FUND'").collect()
    absent = [row for row in links if row["absent_since"] is not None]
    assert len(links) == 2 and len(absent) == 1
    assert absent[0]["manager_name"] == "Outra Gestora"


def test_br_lgpd_01_02_no_cpf_name_or_director_reaches_any_silver_table(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(managers=(PERSON_MANAGER,)), FIRST_SNAPSHOT)

    environment.run_silver("silver-1")

    cpf_pattern = re.compile(r"\d{3}\.?\d{3}\.?\d{3}-?\d{2}")
    for name in ("fund_registry_scd2", "fund_manager_scd2", "quarantine"):
        for row in environment.table(name).collect():
            for value in row.asDict().values():
                text = str(value)
                assert "Fulano" not in text and "52998224725" not in text and "529.982" not in text
                assert not cpf_pattern.fullmatch(text)
    (link,) = environment.table("fund_manager_scd2").where("entity_level = 'FUND'").collect()
    assert link["manager_person_type"] == "PF" and link["manager_name"] is None
    assert re.fullmatch(r"[0-9a-f]{64}", link["manager_key"])


def test_invalid_manager_document_is_quarantined_without_the_raw_line(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(
        _snapshot_members(managers=(("PF", "12AB", "Fulano de Tal"),)), FIRST_SNAPSHOT
    )

    environment.run_silver("silver-1")

    rows = environment.table("quarantine").where("entity = 'fund_registry'").collect()
    assert {row["rejection_code"] for row in rows} == {"INVALID_MANAGER_DOCUMENT"}
    assert all(row["_raw_line"] is None for row in rows)


def test_rerun_without_new_snapshots_does_nothing(environment: RegistryEnvironment) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    before = environment.logical_state()

    summary = environment.run_silver("silver-2")

    assert summary.processed_snapshots == ()
    assert environment.logical_state() == before


def test_full_rebuild_from_the_available_snapshots_gives_the_same_history(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    environment.publish_and_ingest(_snapshot_members(status="CANCELADA"), SECOND_SNAPSHOT)
    environment.run_silver("silver-2")
    incremental = environment.logical_state()

    environment.run_silver("silver-3", full_rebuild=True)

    assert environment.logical_state() == incremental


def test_snapshot_older_than_one_already_applied_is_refused(
    environment: RegistryEnvironment,
) -> None:
    environment.publish_and_ingest(_snapshot_members(), FIRST_SNAPSHOT)
    environment.run_silver("silver-1")
    environment.publish_and_ingest(_snapshot_members(status="CANCELADA"), OLDER_SNAPSHOT)

    with pytest.raises(SnapshotOrderError):
        environment.run_silver("silver-2")
