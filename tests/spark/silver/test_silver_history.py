"""Silver do cad_fi_hist: histórico por período antes da primeira captura própria (BR-SCD-04)."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.source_profiles import LEGACY_FUND_REGISTRY_HISTORY_PROFILE
from finflow.common.clock import FixedClock
from finflow.contracts.registry_layouts import LEGACY_HISTORY_LAYOUTS
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.silver.registry.history import HISTORY_ENTITY
from finflow.silver.registry.history_transformer import RegistryHistoryTransformer
from finflow.silver.registry.snapshots import build_snapshot_versions
from tests.bronze_fixtures import publish_archive
from tests.silver_fixtures import zip_bytes

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
PII_KEY = b"k" * 32
FUND_CNPJ = "00.000.432/0001-00"
MANAGER_CNPJ = "61.472.676/0001-72"
PUBLISHED_AT = datetime(2026, 11, 10, 15, 0, tzinfo=UTC)
LAYOUT_BY_NAME = {layout.name: layout for layout in LEGACY_HISTORY_LAYOUTS}


def _csv(layout_name: str, rows: list[dict[str, str]]) -> bytes:
    columns = LAYOUT_BY_NAME[layout_name].columns
    lines = [";".join(columns)]
    lines += [";".join(row.get(column, "") for column in columns) for row in rows]
    return "\r\n".join([*lines, ""]).encode("latin-1")


def _members() -> dict[str, bytes]:
    base = {"CNPJ_FUNDO": FUND_CNPJ, "DT_REG": "2005-03-31"}
    return {
        "cad_fi_hist_sit.csv": _csv(
            "LEGACY_HISTORY_SIT",
            [
                base | {"SIT": "NORMAL", "DT_INI_SIT": "2005-03-31", "DT_FIM_SIT": "2008-07-18"},
                base | {"SIT": "CANCELADA", "DT_INI_SIT": "2008-07-19"},
                base | {"SIT": "LINHA RUIM", "DT_INI_SIT": "data ruim"},
            ],
        ),
        "cad_fi_hist_gestor.csv": _csv(
            "LEGACY_HISTORY_GESTOR",
            [
                base
                | {
                    "PF_PJ_GESTOR": "PJ",
                    "CPF_CNPJ_GESTOR": MANAGER_CNPJ,
                    "GESTOR": "Gestora A",
                    "DT_INI_GESTOR": "2005-03-31",
                    "DT_FIM_GESTOR": "2006-12-29",
                }
            ],
        ),
        # Fora dos atributos da Silver: entra na Bronze e não na Silver.
        "cad_fi_hist_auditor.csv": _csv(
            "LEGACY_HISTORY_AUDITOR",
            [
                base
                | {
                    "CNPJ_AUDITOR": "",
                    "AUDITOR": "Auditor",
                    "DT_INI_AUDITOR": "2005-03-31",
                    "DT_FIM_AUDITOR": "",
                }
            ],
        ),
    }


class HistoryEnvironment:
    def __init__(self, spark: Any, root: Path) -> None:
        self.spark = spark
        self.root = root
        self.database_path = root / "ops" / "control.sqlite3"
        self.lakehouse_directory = root / "lakehouse"

    def publish_and_ingest(self) -> None:
        published = PUBLISHED_AT.strftime("%a, %d %b %Y %H:%M:%S GMT")
        publish_archive(
            self.database_path,
            self.root / "landing",
            zip_bytes(_members(), PUBLISHED_AT),
            "snapshot",
            HISTORY_ENTITY,
            published,
        )
        BronzeIngestor(
            registry=BronzeIngestionRegistry(self.database_path),
            writer=DeltaBronzeWriter(
                self.spark,
                self.lakehouse_directory / "bronze" / HISTORY_ENTITY,
                LEGACY_FUND_REGISTRY_HISTORY_PROFILE,
            ),
            landing_directory=self.root / "landing",
            staging_directory=self.root / "staging",
            clock=FixedClock(NOW),
            profile=LEGACY_FUND_REGISTRY_HISTORY_PROFILE,
        ).ingest("bronze-run")

    def run_silver(self, run_id: str) -> Any:
        registry = SilverConsumptionRegistry(self.database_path)
        versions = build_snapshot_versions(registry.ingested_csvs((HISTORY_ENTITY,)))
        return RegistryHistoryTransformer(
            self.spark, self.lakehouse_directory, registry, FixedClock(NOW), PII_KEY
        ).transform(run_id, versions)

    def table(self, name: str) -> Any:
        return self.spark.read.format("delta").load(str(self.lakehouse_directory / "silver" / name))


@pytest.fixture
def environment(tmp_path: Path, spark: Any) -> HistoryEnvironment:
    return HistoryEnvironment(spark, tmp_path)


def test_br_scd_04_history_periods_become_versions_marked_with_the_historical_source(
    environment: HistoryEnvironment,
) -> None:
    environment.publish_and_ingest()

    outcome = environment.run_silver("silver-1")

    assert (outcome.fund_versions, outcome.manager_periods, outcome.rejected_rows) == (2, 1, 1)
    versions = sorted(
        environment.table("fund_registry_history").collect(), key=lambda row: row["valid_from"]
    )
    assert [(v["registry_status"], v["valid_to"].isoformat()) for v in versions] == [
        ("NORMAL", "2008-07-18"),
        ("CANCELADA", "9999-12-31"),
    ]
    assert {v["source"] for v in versions} == {"ICVM555_HIST"}
    (manager,) = environment.table("fund_manager_history").collect()
    assert manager["manager_key"] == "61472676000172"


def test_br_scd_04_rerun_rewrites_the_same_history_and_consumes_every_member_once(
    environment: HistoryEnvironment,
) -> None:
    environment.publish_and_ingest()
    environment.run_silver("silver-1")
    first = sorted(
        tuple(r.asDict().items()) for r in environment.table("fund_registry_history").collect()
    )

    environment.run_silver("silver-2")

    second = sorted(
        tuple(r.asDict().items()) for r in environment.table("fund_registry_history").collect()
    )
    assert first == second
    registry = SilverConsumptionRegistry(environment.database_path)
    assert len(registry.consumed_members(HISTORY_ENTITY)) == 3
