"""Monta as seis tabelas do export da Silver a partir de um cenário de falhas e grava em Parquet.

Parquet particionado por `reference_month`, como o Spark vai gravar; a escrita usa o DuckDB, que
só os testes dbt têm instalado (o resto deste pacote roda com o lock padrão).
"""

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from finflow.common.holiday_calendar_config import load_holiday_calendar_config
from finflow.contracts.business_calendar import BusinessCalendar
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import Scenario
from tests.fixtures.silver_export.contract import EXPORT_TABLES, ExportTable
from tests.fixtures.silver_export.reconciliation_standin import reconcile
from tests.fixtures.silver_export.reference_data import (
    build_cdi_rows,
    build_class_total_rows,
    build_synthetic_series,
    synthetic_cnpjs,
)
from tests.fixtures.silver_export.registry_fixture import (
    RegistryPlan,
    SeriesProfile,
    build_registry,
)
from tests.fixtures.silver_export.scenario_silver import (
    ParsedVersion,
    Rejection,
    build_silver,
    parse_version,
)

HOLIDAY_CONFIG_PATH = (
    Path(__file__).resolve().parents[3] / "configs" / "calendars" / "national_holidays.yaml"
)
VERSION_ROLES = ("original", "republished")
# As duas falhas que mascaram o status da série inteira; órfã e cancelada ficam fora delas.
SERIES_WIDE_FAULTS = frozenset({FaultType.BUSINESS_DAY_GAP, FaultType.NAV_IDENTITY_BREAK})
CANCELLATION_DATE = date(2026, 10, 8)
LONG_SERIES_START = date(2026, 8, 31)
LONG_SERIES_END = date(2026, 11, 26)
SKIPPED_DAY = date(2026, 10, 20)
COME_COTAS_SERIES_START = date(2026, 5, 27)
COME_COTAS_SERIES_END = date(2026, 6, 30)
CDI_FIRST_DAY = date(2026, 5, 1)
ZERO_CDI_MONTH = (2026, 9)
SUBCLASS_SERIES_START = date(2026, 10, 26)
LONG_SERIES_END_OF_OCTOBER = date(2026, 10, 30)
SYNTHETIC_SEEDS = {
    "complete": 101,
    "with_gap": 202,
    "come_cotas": 303,
    "subclass_a": 404,
    "subclass_b": 505,
}
SYNTHETIC_SUBCLASS_IDS = ("SYNTHSUBA", "SYNTHSUBB")


@dataclass(frozen=True)
class SilverExport:
    tables: dict[str, list[dict[str, Any]]]
    rejections: list[Rejection]
    registry_plan: RegistryPlan


def load_business_calendar() -> BusinessCalendar:
    return BusinessCalendar.from_config(load_holiday_calendar_config(HOLIDAY_CONFIG_PATH))


def build_silver_export(scenario: Scenario) -> SilverExport:
    """Silver de fixtures: cenário de falhas + fundos sintéticos + cadastro e CDI inventados."""
    calendar = load_business_calendar()
    parsed_versions: list[ParsedVersion] = [
        parse_version(scenario_file)
        for scenario_file in scenario.files
        if scenario_file.role in VERSION_ROLES
    ]
    silver = build_silver(parsed_versions)
    series_with_own_quota = [*silver.fund_daily_rows, *_synthetic_rows(calendar)]
    class_total_rows = _class_total_rows(series_with_own_quota)
    fund_daily_rows = [*series_with_own_quota, *class_total_rows]
    plan = _plan_registry(scenario, fund_daily_rows)
    registry_rows, manager_rows = build_registry(_series_profiles(fund_daily_rows), plan)
    last_cdi_day = max(row["reference_date"] for row in fund_daily_rows)
    tables = {
        "fund_daily": fund_daily_rows,
        "fund_daily_changes": silver.change_rows,
        "fund_registry_scd2": registry_rows,
        "fund_manager_scd2": manager_rows,
        "cdi_daily": build_cdi_rows(calendar, CDI_FIRST_DAY, last_cdi_day, ZERO_CDI_MONTH),
        # O total da classe tem cota nominal 1: a identidade do PL só vale com cota própria.
        "nav_reconciliation": reconcile(series_with_own_quota, registry_rows, calendar),
    }
    return SilverExport(tables, silver.rejections, plan)


def write_silver_export(export: SilverExport, output_dir: Path) -> None:
    """Grava `<output_dir>/<tabela>/` em Parquet, particionado quando o contrato manda."""
    import duckdb  # Import tardio: só os testes dbt têm o duckdb instalado.

    output_dir.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(":memory:")
    try:
        for table in EXPORT_TABLES:
            _write_table(connection, table, export.tables[table.name], output_dir)
    finally:
        connection.close()


def _write_table(
    connection: Any, table: ExportTable, rows: list[dict[str, Any]], root: Path
) -> None:
    connection.execute(table.create_table_statement())
    placeholders = ", ".join("?" for _ in table.columns)
    # O nome da tabela vem do contrato, nunca de entrada externa.
    insert_statement = f'insert into "{table.name}" values ({placeholders})'  # noqa: S608
    connection.executemany(
        insert_statement,
        [[row[column_name] for column_name in table.column_names] for row in rows],
    )
    table_directory = root / table.name
    options = "format parquet, overwrite_or_ignore"
    if table.partition_column:
        target = table_directory
        options += f", partition_by ({table.partition_column})"
    else:
        table_directory.mkdir(parents=True, exist_ok=True)
        target = table_directory / "data_0.parquet"
    connection.execute(f"copy \"{table.name}\" to '{target.as_posix()}' ({options})")


def _class_total_rows(fund_daily_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    class_cnpjs = sorted({row["cnpj"] for row in fund_daily_rows if row["subclass_id"]})
    return [row for cnpj in class_cnpjs for row in build_class_total_rows(fund_daily_rows, cnpj)]


def _synthetic_rows(calendar: BusinessCalendar) -> list[dict[str, Any]]:
    cnpjs = synthetic_cnpjs()
    long_days = _business_days(calendar, LONG_SERIES_START, LONG_SERIES_END)
    come_cotas_days = _business_days(calendar, COME_COTAS_SERIES_START, COME_COTAS_SERIES_END)
    subclass_days = _business_days(calendar, SUBCLASS_SERIES_START, LONG_SERIES_END_OF_OCTOBER)
    subclass_series = [
        row
        for subclass_id, seed_name in zip(
            SYNTHETIC_SUBCLASS_IDS, ("subclass_a", "subclass_b"), strict=True
        )
        for row in build_synthetic_series(
            cnpjs["with_subclasses"],
            subclass_days,
            SYNTHETIC_SEEDS[seed_name],
            subclass_id=subclass_id,
        )
    ]
    return [
        *subclass_series,
        *build_synthetic_series(cnpjs["complete"], long_days, SYNTHETIC_SEEDS["complete"]),
        *build_synthetic_series(
            cnpjs["with_gap"],
            long_days,
            SYNTHETIC_SEEDS["with_gap"],
            skipped_days=frozenset({SKIPPED_DAY}),
        ),
        *build_synthetic_series(
            cnpjs["come_cotas"],
            come_cotas_days,
            SYNTHETIC_SEEDS["come_cotas"],
            come_cotas_days=frozenset(calendar.come_cotas_dates(2026)),
            fund_type="FI",
        ),
    ]


def _business_days(calendar: BusinessCalendar, first_day: date, last_day: date) -> list[date]:
    days = [first_day + timedelta(days=offset) for offset in range((last_day - first_day).days + 1)]
    return [day for day in days if calendar.is_business_day(day)]


def _series_profiles(fund_daily_rows: list[dict[str, Any]]) -> list[SeriesProfile]:
    profiles = {
        (row["cnpj"], row["subclass_id"]): SeriesProfile(
            row["cnpj"], row["subclass_id"], row["fund_type"]
        )
        for row in fund_daily_rows
    }
    return list(profiles.values())


def _plan_registry(scenario: Scenario, fund_daily_rows: list[dict[str, Any]]) -> RegistryPlan:
    masked_series = {
        (fault["natural_key"]["cnpj"], fault["natural_key"]["subclass_id"])
        for fault in scenario.manifest["faults"]
        if fault["natural_key"] and FaultType(fault["fault_type"]) in SERIES_WIDE_FAULTS
    }
    base_series = sorted(
        {
            (row["cnpj"], row["subclass_id"])
            for row in fund_daily_rows
            if row["valid_from_file"] in {file.sha256 for file in scenario.files}
        }
    )
    candidates = [series for series in base_series if series not in masked_series]
    return RegistryPlan(candidates[0], candidates[1], CANCELLATION_DATE)
