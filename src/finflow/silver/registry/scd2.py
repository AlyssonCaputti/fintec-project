"""Histórico SCD2 do cadastro a partir de snapshots ordenados (BR-SCD-01 a BR-SCD-03)."""

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date, timedelta

from finflow.common.errors import SnapshotOrderError

OPEN_ENDED = date(9999, 12, 31)
ONE_DAY = timedelta(days=1)

EntityKey = tuple[str, ...]
Attributes = Mapping[str, str | None]


@dataclass(frozen=True)
class RegistrySnapshot:
    """Uma captura do cadastro: data de referência (Last-Modified) e atributos por entidade."""

    snapshot_date: date
    records: Mapping[EntityKey, Attributes]


@dataclass(frozen=True)
class Scd2Version:
    entity_key: EntityKey
    attributes: Attributes
    attr_hash: str
    valid_from: date
    valid_to: date
    is_current: bool
    # Primeira captura em que a entidade deixou de aparecer; a versão continua aberta (BR-SCD-03).
    absent_since: date | None


def attribute_hash(attributes: Attributes) -> str:
    """Hash estável dos atributos rastreados; só detecta mudança, nunca é identidade."""
    canonical_text = json.dumps(attributes, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical_text.encode("utf-8")).hexdigest()


def build_scd2_versions(snapshots: Iterable[RegistrySnapshot]) -> list[Scd2Version]:
    """Reconstrói todas as versões; o resultado depende só dos snapshots, não de execuções."""
    closed_versions: list[Scd2Version] = []
    current_by_key: dict[EntityKey, Scd2Version] = {}
    previous_date: date | None = None
    for snapshot in snapshots:
        _require_increasing(previous_date, snapshot.snapshot_date)
        previous_date = snapshot.snapshot_date
        _apply_snapshot(snapshot, current_by_key, closed_versions)
    return [*closed_versions, *current_by_key.values()]


def _require_increasing(previous_date: date | None, snapshot_date: date) -> None:
    if previous_date is not None and snapshot_date <= previous_date:
        raise SnapshotOrderError(
            f"snapshot de {snapshot_date.isoformat()} depois de {previous_date.isoformat()}"
        )


def _apply_snapshot(
    snapshot: RegistrySnapshot,
    current_by_key: dict[EntityKey, Scd2Version],
    closed_versions: list[Scd2Version],
) -> None:
    for entity_key, attributes in snapshot.records.items():
        current = current_by_key.get(entity_key)
        if current is None:
            current_by_key[entity_key] = _open_version(entity_key, attributes, snapshot)
        elif current.attr_hash == attribute_hash(attributes):
            current_by_key[entity_key] = replace(current, absent_since=None)
        else:
            closed_versions.append(_close_version(current, snapshot.snapshot_date))
            current_by_key[entity_key] = _open_version(entity_key, attributes, snapshot)
    for entity_key, current in current_by_key.items():
        if entity_key not in snapshot.records and current.absent_since is None:
            current_by_key[entity_key] = replace(current, absent_since=snapshot.snapshot_date)


def _open_version(
    entity_key: EntityKey, attributes: Attributes, snapshot: RegistrySnapshot
) -> Scd2Version:
    return Scd2Version(
        entity_key=entity_key,
        attributes=dict(attributes),
        attr_hash=attribute_hash(attributes),
        valid_from=snapshot.snapshot_date,
        valid_to=OPEN_ENDED,
        is_current=True,
        absent_since=None,
    )


def _close_version(version: Scd2Version, next_snapshot_date: date) -> Scd2Version:
    return replace(version, valid_to=next_snapshot_date - ONE_DAY, is_current=False)
