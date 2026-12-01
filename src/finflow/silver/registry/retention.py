"""Expurgo dos snapshots brutos do cadastro 90 dias depois de consumidos (ADR-0006)."""

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path

from finflow.common.clock import BRAZIL_TIMEZONE
from finflow.common.errors import LandingIntegrityError
from finflow.common.http_dates import parse_last_modified
from finflow.common.logging import get_run_logger
from finflow.ops.retention_registry import ConsumedVersion, PurgedSnapshot, RetentionRegistry

RETENTION_DAYS = 90


def purge_expired_snapshots(
    registry: RetentionRegistry,
    landing_directory: Path,
    entity: str,
    sources: Sequence[str],
    now: datetime,
    run_id: str,
    retention_days: int = RETENTION_DAYS,
) -> list[PurgedSnapshot]:
    """Apaga o bruto vencido e grava cada arquivo como fato; nunca apaga em silêncio.

    A versão mais nova de cada fonte fica: é o ponto de partida do reprocessamento. Versão que a
    Silver ainda não consumiu por inteiro nem aparece aqui (ADR-0006).
    """
    logger = get_run_logger(__name__, run_id)
    cutoff = now - timedelta(days=retention_days)
    purged: list[PurgedSnapshot] = []
    for source in sources:
        versions = registry.consumed_versions(entity, [source])
        for version in _all_but_newest(versions):
            if version.consumed_at > cutoff:
                continue
            _delete_from_landing(landing_directory, version)
            purged.append(_purge_fact(version, run_id, now))
            logger.info(
                "snapshot bruto do cadastro expurgado",
                fields={
                    "reason": "LGPD_RETENTION",
                    "source": version.source,
                    "sha256": version.sha256,
                    "snapshot_date": purged[-1].snapshot_date,
                },
            )
    registry.record(purged)
    return purged


def _all_but_newest(versions: Sequence[ConsumedVersion]) -> list[ConsumedVersion]:
    if not versions:
        return []
    newest = max(versions, key=lambda version: version.arrival_order)
    return [version for version in versions if version is not newest]


def _delete_from_landing(landing_directory: Path, version: ConsumedVersion) -> None:
    landing_root = landing_directory.resolve()
    file_path = (landing_directory / version.landing_path).resolve()
    if not file_path.is_relative_to(landing_root):
        raise LandingIntegrityError(f"caminho fora da landing: {version.landing_path}")
    # Arquivo já ausente (queda entre apagar e gravar o fato) só precisa do registro.
    file_path.unlink(missing_ok=True)


def _purge_fact(version: ConsumedVersion, run_id: str, now: datetime) -> PurgedSnapshot:
    published_at = parse_last_modified(version.last_modified)
    snapshot_date = (
        published_at.astimezone(BRAZIL_TIMEZONE).date().isoformat() if published_at else ""
    )
    return PurgedSnapshot(
        run_id=run_id,
        source=version.source,
        source_file_sha256=version.sha256,
        snapshot_date=snapshot_date,
        landing_path=version.landing_path,
        purged_at=now,
    )
