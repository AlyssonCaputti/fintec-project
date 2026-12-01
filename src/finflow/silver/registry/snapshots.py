"""Snapshots do cadastro na Bronze: data de cada um e quais a Silver ainda precisa aplicar."""

from collections.abc import Collection, Sequence

from finflow.common.clock import BRAZIL_TIMEZONE
from finflow.common.errors import SnapshotOrderError
from finflow.common.http_dates import parse_last_modified
from finflow.ops.silver_consumption_registry import IngestedCsv
from finflow.silver.fund_daily.versions import CsvVersion


def build_snapshot_versions(ingested_csvs: Sequence[IngestedCsv]) -> list[CsvVersion]:
    """A partição de um snapshot é o dia do Last-Modified em São Paulo, como na Bronze."""
    versions = []
    for ingested_csv in ingested_csvs:
        published_at = parse_last_modified(ingested_csv.last_modified)
        if published_at is None:
            continue
        versions.append(
            CsvVersion(
                source_file_sha256=ingested_csv.source_file_sha256,
                csv_member=ingested_csv.csv_member,
                bronze_partition=published_at.astimezone(BRAZIL_TIMEZONE).date().isoformat(),
                layout=ingested_csv.layout,
                rows_in_bronze=ingested_csv.rows_written,
                arrival_order=ingested_csv.arrival_order,
                published_at=published_at,
            )
        )
    return versions


def select_snapshot_dates(
    versions: Sequence[CsvVersion],
    consumed_members: Collection[tuple[str, str]],
    full_rebuild: bool,
) -> list[str]:
    """Datas a aplicar, em ordem; o histórico não volta no tempo (BR-SCD-02)."""
    all_dates = sorted({version.bronze_partition for version in versions})
    if full_rebuild:
        return all_dates
    consumed_dates = [
        version.bronze_partition for version in versions if version.member_key in consumed_members
    ]
    pending_dates = sorted(
        {
            version.bronze_partition
            for version in versions
            if version.member_key not in consumed_members
        }
    )
    if consumed_dates and pending_dates and pending_dates[0] < max(consumed_dates):
        raise SnapshotOrderError(
            f"snapshot de {pending_dates[0]} chegou depois do de {max(consumed_dates)}; "
            "só o rebuild completo reaplica o histórico"
        )
    return pending_dates


def members_of_snapshot(versions: Sequence[CsvVersion], snapshot_date: str) -> list[CsvVersion]:
    """Cada versão do arquivo é um cadastro inteiro: no mesmo dia vale a que chegou por último."""
    of_date = [version for version in versions if version.bronze_partition == snapshot_date]
    latest_arrival = max(version.arrival_order for version in of_date)
    return [version for version in of_date if version.arrival_order == latest_arrival]
