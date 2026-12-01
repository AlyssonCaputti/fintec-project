"""Esquema de cada tabela do export da Silver para a Gold, na ordem e com os tipos do dbt.

É a transcrição executável do SDD §5.4.1: o export em Spark e as fixtures dos testes do dbt
partem deste mesmo contrato.
"""

from dataclasses import dataclass

PARTITION_COLUMN = "reference_month"
OPEN_ENDED_VALID_TO = "9999-12-31"


@dataclass(frozen=True)
class ExportTable:
    name: str
    columns: tuple[tuple[str, str], ...]
    partition_column: str | None = None

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column_name for column_name, _ in self.columns)

    @property
    def spark_select_expressions(self) -> tuple[str, ...]:
        return tuple(
            f"cast(`{name}` as {_spark_type(sql_type)}) as `{name}`"
            for name, sql_type in self.columns
        )

    def create_table_statement(self) -> str:
        column_definitions = ", ".join(f'"{name}" {sql_type}' for name, sql_type in self.columns)
        return f'create table "{self.name}" ({column_definitions})'


FUND_DAILY = ExportTable(
    "fund_daily",
    (
        ("fund_type", "varchar"),
        ("cnpj", "varchar"),
        ("subclass_id", "varchar"),
        ("reference_date", "date"),
        ("total_value", "decimal(17,2)"),
        ("quota_value", "decimal(27,12)"),
        ("net_asset_value", "decimal(17,2)"),
        ("inflow", "decimal(17,2)"),
        ("outflow", "decimal(17,2)"),
        ("shareholders", "integer"),
        ("source_layout", "varchar"),
        ("record_hash", "varchar"),
        ("valid_from_file", "varchar"),
        ("source_line_number", "integer"),
        ("first_seen_at", "timestamp"),
        ("last_changed_at", "timestamp"),
        ("flag_negative_nav", "boolean"),
        ("flag_missing_in_latest", "boolean"),
        ("_run_id", "varchar"),
        (PARTITION_COLUMN, "varchar"),
    ),
    PARTITION_COLUMN,
)

FUND_DAILY_CHANGES = ExportTable(
    "fund_daily_changes",
    (
        ("cnpj", "varchar"),
        ("subclass_id", "varchar"),
        ("reference_date", "date"),
        ("field_name", "varchar"),
        ("previous_value", "varchar"),
        ("new_value", "varchar"),
        ("previous_file_sha256", "varchar"),
        ("new_file_sha256", "varchar"),
        ("changed_at", "timestamp"),
        ("_run_id", "varchar"),
    ),
)

FUND_REGISTRY_SCD2 = ExportTable(
    "fund_registry_scd2",
    (
        ("cnpj", "varchar"),
        ("subclass_id", "varchar"),
        ("entity_level", "varchar"),
        ("fund_type", "varchar"),
        ("fund_name", "varchar"),
        ("registry_status", "varchar"),
        ("anbima_classification", "varchar"),
        ("administrator_name", "varchar"),
        ("valid_from", "date"),
        ("valid_to", "date"),
        ("is_current", "boolean"),
        ("attr_hash", "varchar"),
    ),
)

FUND_MANAGER_SCD2 = ExportTable(
    "fund_manager_scd2",
    (
        ("cnpj", "varchar"),
        ("subclass_id", "varchar"),
        ("manager_key", "varchar"),
        ("manager_name", "varchar"),
        ("manager_person_type", "varchar"),
        ("valid_from", "date"),
        ("valid_to", "date"),
        ("is_current", "boolean"),
    ),
)

CDI_DAILY = ExportTable(
    "cdi_daily",
    (
        ("rate_date", "date"),
        ("daily_rate_pct", "decimal(12,8)"),
        ("daily_factor", "decimal(20,16)"),
        ("_run_id", "varchar"),
    ),
)

NAV_RECONCILIATION = ExportTable(
    "nav_reconciliation",
    (
        ("cnpj", "varchar"),
        ("subclass_id", "varchar"),
        ("reference_date", "date"),
        ("previous_reference_date", "date"),
        ("reconciliation_status", "varchar"),
        ("reconciliation_flags", "varchar[]"),
        ("explained_reason", "varchar"),
        ("missing_business_days", "integer"),
        ("net_asset_value", "decimal(17,2)"),
        ("previous_net_asset_value", "decimal(17,2)"),
        ("quota_value", "decimal(27,12)"),
        ("previous_quota_value", "decimal(27,12)"),
        ("inflow", "decimal(17,2)"),
        ("outflow", "decimal(17,2)"),
        ("implied_flow", "decimal(38,18)"),
        ("reported_flow", "decimal(38,2)"),
        ("divergence", "decimal(38,18)"),
        ("relative_divergence", "decimal(38,18)"),
        ("source_file_sha256", "varchar"),
        ("previous_source_file_sha256", "varchar"),
        ("_run_id", "varchar"),
        (PARTITION_COLUMN, "varchar"),
    ),
    PARTITION_COLUMN,
)

EXPORT_TABLES = (
    FUND_DAILY,
    FUND_DAILY_CHANGES,
    FUND_REGISTRY_SCD2,
    FUND_MANAGER_SCD2,
    CDI_DAILY,
    NAV_RECONCILIATION,
)


def _spark_type(sql_type: str) -> str:
    if sql_type.endswith("[]"):
        return f"array<{_spark_type(sql_type[:-2])}>"
    return "string" if sql_type == "varchar" else sql_type
