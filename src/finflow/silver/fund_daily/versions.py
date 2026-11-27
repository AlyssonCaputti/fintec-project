"""Versões de CSV que alimentam a Silver, a partição de cada uma e a precedência entre elas."""

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime

from finflow.common.clock import BRAZIL_TIMEZONE
from finflow.common.errors import InvalidLastModifiedError
from finflow.contracts.fund_daily_layouts import competence_of_member
from finflow.ops.silver_consumption_registry import IngestedCsv

# Versão sem Last-Modified fica atrás de todas as que têm, e o sha256 desempata entre elas.
UNKNOWN_PUBLICATION = datetime.min.replace(tzinfo=UTC)


@dataclass(frozen=True)
class CsvVersion:
    source_file_sha256: str
    csv_member: str
    bronze_partition: str
    layout: str
    rows_in_bronze: int
    published_at: datetime | None

    @property
    def member_key(self) -> tuple[str, str]:
        return (self.source_file_sha256, self.csv_member)

    @property
    def file_date(self) -> date | None:
        """Data da versão no calendário da CVM: teto da data de competência (BR-VAL-04)."""
        if self.published_at is None:
            return None
        return self.published_at.astimezone(BRAZIL_TIMEZONE).date()

    @property
    def precedence_key(self) -> tuple[datetime, str]:
        """BR-CDC-03: maior Last-Modified vence; empate vai para o maior sha256."""
        return (self.published_at or UNKNOWN_PUBLICATION, self.source_file_sha256)


def build_csv_versions(ingested_csvs: Sequence[IngestedCsv]) -> list[CsvVersion]:
    return [
        CsvVersion(
            source_file_sha256=ingested_csv.source_file_sha256,
            csv_member=ingested_csv.csv_member,
            # Mesma regra da Bronze: o CSV mensal do ZIP anual vai para a partição do seu mês.
            bronze_partition=competence_of_member(ingested_csv.csv_member, ingested_csv.competence),
            layout=ingested_csv.layout,
            rows_in_bronze=ingested_csv.rows_written,
            published_at=parse_last_modified(ingested_csv.last_modified),
        )
        for ingested_csv in ingested_csvs
    ]


def parse_last_modified(last_modified: str | None) -> datetime | None:
    """Converte a data HTTP (RFC 7231) guardada pela extração em instante UTC."""
    if last_modified is None:
        return None
    try:
        published_at = parsedate_to_datetime(last_modified)
    except (TypeError, ValueError) as error:
        raise InvalidLastModifiedError(
            f"Last-Modified fora do formato HTTP: {last_modified!r}"
        ) from error
    if published_at.tzinfo is None:
        # "-0000" na data HTTP quer dizer UTC sem fuso declarado; o email.utils devolve ingênuo.
        return published_at.replace(tzinfo=UTC)
    return published_at.astimezone(UTC)


def order_by_precedence(versions: Collection[CsvVersion]) -> list[CsvVersion]:
    """Da mais antiga para a vigente; o resultado não depende da ordem de entrada."""
    return sorted(versions, key=lambda version: version.precedence_key)


def affected_partitions(
    versions: Collection[CsvVersion], consumed_members: Collection[tuple[str, str]]
) -> list[str]:
    """BR-CDC-06: competências com algum CSV que a Silver ainda não incorporou."""
    return sorted(
        {
            version.bronze_partition
            for version in versions
            if version.member_key not in consumed_members
        }
    )


def all_partitions(versions: Collection[CsvVersion]) -> list[str]:
    return sorted({version.bronze_partition for version in versions})


def versions_of_partition(versions: Collection[CsvVersion], partition: str) -> list[CsvVersion]:
    return order_by_precedence(
        [version for version in versions if version.bronze_partition == partition]
    )
