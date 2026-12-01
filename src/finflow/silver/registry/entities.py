"""Cadastro de um snapshot: hierarquia fundo/classe/subclasse e gestor 1:N (BR-SCD-06, BR-LGPD)."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date

from finflow.common.errors import InvalidManagerDocumentError
from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.silver.registry.manager import ManagerReference, resolve_manager
from finflow.silver.registry.scd2 import RegistrySnapshot

Row = Mapping[str, str | None]

FUND = "FUND"
CLASS = "CLASS"
SUBCLASS = "SUBCLASS"
LEGACY = "LEGACY"

INVALID_CNPJ = ("INVALID_CNPJ", "BR-VAL-03")
INVALID_MANAGER_DOCUMENT = ("INVALID_MANAGER_DOCUMENT", "BR-LGPD-01")
ORPHAN_HIERARCHY = ("ORPHAN_HIERARCHY", "BR-SCD-06")
DUPLICATE_IN_FILE = ("DUPLICATE_IN_FILE", "BR-KEY-04")


@dataclass(frozen=True)
class RegistryRows:
    """Linhas da Bronze de um snapshot, na ordem (membro, linha) do arquivo."""

    fund: Sequence[Row] = ()
    classes: Sequence[Row] = ()
    subclasses: Sequence[Row] = ()
    legacy: Sequence[Row] = ()


@dataclass(frozen=True)
class RegistryRejection:
    """Rejeição sem a linha bruta: ela tem CPF e nomes de pessoa física (BR-LGPD-02)."""

    rejection_code: str
    rule_id: str
    detail: str
    source_file_sha256: str
    csv_member: str
    line_number: int


@dataclass(frozen=True)
class SnapshotEntities:
    """Entidades do snapshot prontas para o SCD2: cadastro e ponte fundo × gestor."""

    registry: RegistrySnapshot
    managers: RegistrySnapshot
    rejections: list[RegistryRejection] = field(default_factory=list)


@dataclass(frozen=True)
class _Fund:
    registry_id: str
    cnpj: str
    administrator_name: str | None
    managers: tuple[ManagerReference, ...]


def build_snapshot_entities(
    snapshot_date: date, rows: RegistryRows, pii_key: bytes
) -> SnapshotEntities:
    """A hierarquia herda administrador e gestores do fundo; o que não fecha vai à quarentena."""
    builder = _SnapshotBuilder(pii_key)
    funds = builder.add_funds(rows.fund)
    classes = builder.add_classes(rows.classes, funds)
    builder.add_subclasses(rows.subclasses, classes)
    builder.add_legacy(rows.legacy)
    return SnapshotEntities(
        registry=RegistrySnapshot(snapshot_date, builder.registry_records),
        managers=RegistrySnapshot(snapshot_date, builder.manager_records),
        rejections=builder.rejections,
    )


class _SnapshotBuilder:
    def __init__(self, pii_key: bytes) -> None:
        self._pii_key = pii_key
        self.registry_records: dict[tuple[str, ...], dict[str, str | None]] = {}
        self.manager_records: dict[tuple[str, ...], dict[str, str | None]] = {}
        self.rejections: list[RegistryRejection] = []

    def add_funds(self, fund_rows: Sequence[Row]) -> dict[str, _Fund]:
        funds: dict[str, _Fund] = {}
        for registry_id, group in _group_by(fund_rows, "ID_Registro_Fundo").items():
            first = group[0]
            cnpj = self._valid_cnpj(first, first.get("CNPJ_Fundo"))
            if cnpj is None:
                continue
            administrator = _text(first.get("Administrador"))
            managers = self._managers_of(group, "Tipo_Pessoa_Gestor", "CPF_CNPJ_Gestor", "Gestor")
            funds[registry_id] = _Fund(registry_id, cnpj, administrator, managers)
            self.registry_records[(FUND, registry_id)] = _attributes(
                cnpj,
                "",
                _text(first.get("Tipo_Fundo")),
                first.get("Denominacao_Social"),
                first.get("Situacao"),
                None,
                administrator,
            )
            self._link_managers(FUND, registry_id, cnpj, "", managers)
        return funds

    def add_classes(
        self, class_rows: Sequence[Row], funds: Mapping[str, _Fund]
    ) -> dict[str, tuple[str, _Fund, str | None]]:
        classes: dict[str, tuple[str, _Fund, str | None]] = {}
        for row in self._first_of_each(class_rows, "ID_Registro_Classe"):
            fund = funds.get(_text(row.get("ID_Registro_Fundo")) or "")
            if fund is None:
                self._reject(ORPHAN_HIERARCHY, "classe sem o fundo no snapshot", row)
                continue
            cnpj = self._valid_cnpj(row, row.get("CNPJ_Classe"))
            if cnpj is None:
                continue
            class_id = _text(row.get("ID_Registro_Classe")) or ""
            anbima = _text(row.get("Classificacao_Anbima"))
            classes[class_id] = (cnpj, fund, anbima)
            self.registry_records[(CLASS, class_id)] = _attributes(
                cnpj,
                "",
                _text(row.get("Tipo_Classe")),
                row.get("Denominacao_Social"),
                row.get("Situacao"),
                anbima,
                fund.administrator_name,
            )
            self._link_managers(CLASS, class_id, cnpj, "", fund.managers)
        return classes

    def add_subclasses(
        self, subclass_rows: Sequence[Row], classes: Mapping[str, tuple[str, _Fund, str | None]]
    ) -> None:
        for row in self._first_of_each(subclass_rows, "ID_Subclasse"):
            class_id = _text(row.get("ID_Registro_Classe")) or ""
            parent = classes.get(class_id)
            if parent is None:
                self._reject(ORPHAN_HIERARCHY, "subclasse sem a classe no snapshot", row)
                continue
            cnpj, fund, anbima = parent
            subclass_id = _text(row.get("ID_Subclasse")) or ""
            parent_fund_type = self.registry_records[(CLASS, class_id)]["fund_type"]
            self.registry_records[(SUBCLASS, subclass_id)] = _attributes(
                cnpj,
                subclass_id,
                parent_fund_type,
                row.get("Denominacao_Social"),
                row.get("Situacao"),
                anbima,
                fund.administrator_name,
            )
            self._link_managers(SUBCLASS, subclass_id, cnpj, subclass_id, fund.managers)

    def add_legacy(self, legacy_rows: Sequence[Row]) -> None:
        for group in _group_by_key(legacy_rows, _legacy_key).values():
            first = group[0]
            cnpj = self._valid_cnpj(first, first.get("CNPJ_FUNDO"))
            if cnpj is None:
                continue
            registry_id = _legacy_key(first)
            self.registry_records[(LEGACY, registry_id)] = _attributes(
                cnpj,
                "",
                _text(first.get("TP_FUNDO")),
                first.get("DENOM_SOCIAL"),
                first.get("SIT"),
                _text(first.get("CLASSE_ANBIMA")),
                _text(first.get("ADMIN")),
            )
            managers = self._managers_of(group, "PF_PJ_GESTOR", "CPF_CNPJ_GESTOR", "GESTOR")
            self._link_managers(LEGACY, registry_id, cnpj, "", managers)

    def _link_managers(
        self,
        level: str,
        registry_id: str,
        cnpj: str,
        subclass_id: str,
        managers: Sequence[ManagerReference],
    ) -> None:
        for manager in managers:
            self.manager_records[(level, registry_id, manager.manager_key)] = {
                "cnpj": cnpj,
                "subclass_id": subclass_id,
                "manager_name": manager.manager_name,
                "manager_person_type": manager.manager_person_type,
            }

    def _managers_of(
        self, group: Sequence[Row], type_column: str, document_column: str, name_column: str
    ) -> tuple[ManagerReference, ...]:
        managers: dict[str, ManagerReference] = {}
        for row in group:
            try:
                manager = resolve_manager(
                    row.get(type_column) or "",
                    row.get(document_column) or "",
                    row.get(name_column) or "",
                    self._pii_key,
                )
            except InvalidManagerDocumentError:
                # Sem o valor na mensagem: o documento pode ser um CPF (BR-LGPD-03).
                self._reject(INVALID_MANAGER_DOCUMENT, "documento do gestor fora do formato", row)
                continue
            if manager is not None:
                managers.setdefault(manager.manager_key, manager)
        return tuple(managers.values())

    def _first_of_each(self, rows: Sequence[Row], id_column: str) -> list[Row]:
        seen: set[str] = set()
        first_rows: list[Row] = []
        for row in rows:
            identifier = _text(row.get(id_column)) or ""
            if identifier in seen:
                self._reject(DUPLICATE_IN_FILE, "identificador repetido no arquivo", row)
                continue
            seen.add(identifier)
            first_rows.append(row)
        return first_rows

    def _valid_cnpj(self, row: Row, raw_cnpj: str | None) -> str | None:
        normalized_cnpj = normalize_cnpj(raw_cnpj or "")
        if has_valid_check_digits(normalized_cnpj):
            return normalized_cnpj
        self._reject(INVALID_CNPJ, "CNPJ com formato ou dígitos verificadores inválidos", row)
        return None

    def _reject(self, rule: tuple[str, str], detail: str, row: Row) -> None:
        code, rule_id = rule
        self.rejections.append(
            RegistryRejection(
                code,
                rule_id,
                detail,
                row.get("_source_file_sha256") or "",
                row.get("_csv_member") or "",
                int(row.get("_line_number") or 0),
            )
        )


def _group_by(rows: Sequence[Row], id_column: str) -> dict[str, list[Row]]:
    return _group_by_key(rows, lambda row: _text(row.get(id_column)) or "")


def _group_by_key(rows: Sequence[Row], key_of: Callable[[Row], str]) -> dict[str, list[Row]]:
    groups: dict[str, list[Row]] = {}
    for row in rows:
        groups.setdefault(key_of(row), []).append(row)
    return groups


def _attributes(
    cnpj: str,
    subclass_id: str,
    fund_type: str | None,
    fund_name: str | None,
    registry_status: str | None,
    anbima_classification: str | None,
    administrator_name: str | None,
) -> dict[str, str | None]:
    return {
        "cnpj": cnpj,
        "subclass_id": subclass_id,
        "fund_type": fund_type,
        "fund_name": _text(fund_name),
        "registry_status": _text(registry_status),
        "anbima_classification": anbima_classification,
        "administrator_name": administrator_name,
    }


def _legacy_key(row: Row) -> str:
    return f"{_text(row.get('TP_FUNDO')) or ''}:{normalize_cnpj(row.get('CNPJ_FUNDO') or '')}"


def _text(value: str | None) -> str | None:
    stripped_value = (value or "").strip()
    return stripped_value or None
