"""Cadastro de fixtures com histórico (SCD2) e gestoras como relação 1:N (BR-SCD-02, BR-SCD-05).

Papéis, atribuídos por ordem às séries "comuns" (as que não são órfã nem canceladas):
0 troca de nome em 2026-10-06; 1 troca de gestora em 2026-10-09; 2 duas gestoras ao mesmo
tempo; 3 gestor pessoa física; as demais alternam entre Alfa e Beta.
"""

import hashlib
from dataclasses import dataclass
from datetime import date
from typing import Any

from tests.fixtures.silver_export.contract import OPEN_ENDED_VALID_TO
from tests.fixtures.silver_export.reference_data import (
    ALPHA_MANAGER,
    ANBIMA_CLASSIFICATIONS,
    BETA_MANAGER,
    GAMMA_MANAGER,
    PERSON_MANAGER,
    REGISTRY_START,
    Manager,
)

SeriesKey = tuple[str, str]
NAME_CHANGE_DATE = date(2026, 10, 6)
MANAGER_CHANGE_DATE = date(2026, 10, 9)
NORMAL_STATUS = "Em Funcionamento Normal"
CANCELED_STATUS = "Cancelado"
ADMINISTRATOR_NAME = "Administradora Fixture"
OPEN_END = date.fromisoformat(OPEN_ENDED_VALID_TO)
NAME_CHANGE_ROLE, MANAGER_CHANGE_ROLE, TWO_MANAGERS_ROLE, PERSON_MANAGER_ROLE = range(4)


@dataclass(frozen=True)
class SeriesProfile:
    cnpj: str
    subclass_id: str
    fund_type: str

    @property
    def key(self) -> SeriesKey:
        return (self.cnpj, self.subclass_id)


@dataclass(frozen=True)
class RegistryPlan:
    orphan_series: SeriesKey
    canceled_series: SeriesKey
    cancellation_date: date


@dataclass(frozen=True)
class _Version:
    name: str
    status: str
    valid_from: date
    valid_to: date


def build_registry(
    profiles: list[SeriesProfile], plan: RegistryPlan
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Devolve as linhas de `fund_registry_scd2` e de `fund_manager_scd2`."""
    registry_rows: list[dict[str, Any]] = []
    manager_rows: list[dict[str, Any]] = []
    ordinary_position = 0
    for index, profile in enumerate(sorted(profiles, key=lambda item: item.key)):
        if profile.key == plan.orphan_series:
            continue
        versions = _versions_for(profile, index, plan, ordinary_position)
        registry_rows.extend(_registry_row(profile, index, version) for version in versions)
        is_ordinary = profile.key != plan.canceled_series
        managers = _manager_periods(ordinary_position if is_ordinary else None, index)
        manager_rows.extend(_manager_row(profile, *period) for period in managers)
        ordinary_position += is_ordinary
    return registry_rows, manager_rows


def _versions_for(
    profile: SeriesProfile, index: int, plan: RegistryPlan, ordinary_position: int
) -> list[_Version]:
    base_name = f"Fundo Fixture {index:02d}"
    if profile.key == plan.canceled_series:
        return [
            _Version(base_name, NORMAL_STATUS, REGISTRY_START, _day_before(plan.cancellation_date)),
            _Version(base_name, CANCELED_STATUS, plan.cancellation_date, OPEN_END),
        ]
    if ordinary_position == NAME_CHANGE_ROLE:
        return [
            _Version(base_name, NORMAL_STATUS, REGISTRY_START, _day_before(NAME_CHANGE_DATE)),
            _Version(f"{base_name} Renomeado", NORMAL_STATUS, NAME_CHANGE_DATE, OPEN_END),
        ]
    return [_Version(base_name, NORMAL_STATUS, REGISTRY_START, OPEN_END)]


def _manager_periods(ordinary_position: int | None, index: int) -> list[tuple[Manager, date, date]]:
    if ordinary_position == MANAGER_CHANGE_ROLE:
        return [
            (ALPHA_MANAGER, REGISTRY_START, _day_before(MANAGER_CHANGE_DATE)),
            (BETA_MANAGER, MANAGER_CHANGE_DATE, OPEN_END),
        ]
    if ordinary_position == TWO_MANAGERS_ROLE:
        return [
            (ALPHA_MANAGER, REGISTRY_START, OPEN_END),
            (GAMMA_MANAGER, REGISTRY_START, OPEN_END),
        ]
    if ordinary_position == PERSON_MANAGER_ROLE:
        return [(PERSON_MANAGER, REGISTRY_START, OPEN_END)]
    alternating = ALPHA_MANAGER if index % 2 == 0 else BETA_MANAGER
    return [(alternating, REGISTRY_START, OPEN_END)]


def _registry_row(profile: SeriesProfile, index: int, version: _Version) -> dict[str, Any]:
    classification = ANBIMA_CLASSIFICATIONS[index % len(ANBIMA_CLASSIFICATIONS)]
    attributes = f"{version.name}|{version.status}|{classification}"
    return {
        "cnpj": profile.cnpj,
        "subclass_id": profile.subclass_id,
        "entity_level": "SUBCLASS" if profile.subclass_id else "CLASS",
        "fund_type": profile.fund_type,
        "fund_name": version.name,
        "registry_status": version.status,
        "anbima_classification": classification,
        "administrator_name": ADMINISTRATOR_NAME,
        "valid_from": version.valid_from,
        "valid_to": version.valid_to,
        "is_current": version.valid_to == OPEN_END,
        "attr_hash": hashlib.sha256(attributes.encode()).hexdigest(),
    }


def _manager_row(
    profile: SeriesProfile, manager: Manager, valid_from: date, valid_to: date
) -> dict[str, Any]:
    return {
        "cnpj": profile.cnpj,
        "subclass_id": profile.subclass_id,
        "manager_key": manager.key,
        "manager_name": manager.name,
        "manager_person_type": manager.person_type,
        "valid_from": valid_from,
        "valid_to": valid_to,
        "is_current": valid_to == OPEN_END,
    }


def _day_before(day: date) -> date:
    return date.fromordinal(day.toordinal() - 1)
