"""Abertura do banco de controle: WAL, busy_timeout configurável e migrações versionadas."""

import os
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

from finflow.common.errors import ConfigurationError
from finflow.ops.control_schema import MIGRATIONS

BUSY_TIMEOUT_VARIABLE = "FINFLOW_SQLITE_BUSY_TIMEOUT_MS"
DEFAULT_BUSY_TIMEOUT_MS = 5000
CURRENT_SCHEMA_VERSION = len(MIGRATIONS)

Migration = Sequence[str]


@contextmanager
def connect_control_database(database_path: Path) -> Iterator[sqlite3.Connection]:
    """Conexão com commit/rollback ao sair; o banco já chega migrado para a versão do código."""
    database_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(database_path, timeout=resolve_busy_timeout_ms() / 1000)
    try:
        # WAL é persistente no arquivo; leitores não bloqueiam o escritor.
        connection.execute("PRAGMA journal_mode = WAL")
        migrate(connection, MIGRATIONS)
        # O context manager do sqlite3 faz commit/rollback, mas não fecha a conexão.
        with connection:
            yield connection
    finally:
        connection.close()


def resolve_busy_timeout_ms() -> int:
    raw_value = os.environ.get(BUSY_TIMEOUT_VARIABLE)
    if not raw_value:
        return DEFAULT_BUSY_TIMEOUT_MS
    if not raw_value.isdecimal():
        raise ConfigurationError(
            f"{BUSY_TIMEOUT_VARIABLE} deve ser um inteiro de milissegundos, veio {raw_value!r}"
        )
    return int(raw_value)


def migrate(connection: sqlite3.Connection, migrations: Sequence[Migration]) -> None:
    """Aplica, em ordem, só as migrações que o banco ainda não tem.

    Cada migração roda numa transação junto com a atualização de user_version: se uma instrução
    falha, o banco fica na versão anterior. BEGIN IMMEDIATE serializa processos concorrentes, e a
    versão é lida de novo dentro da transação para não aplicar a mesma migração duas vezes.
    """
    stored_version = _stored_version(connection)
    if stored_version > len(migrations):
        raise ConfigurationError(
            f"banco de controle na versão {stored_version}, mais novo que o código "
            f"({len(migrations)}); atualize o FinFlow antes de usá-lo"
        )
    if stored_version == len(migrations):
        return
    for target_version, statements in enumerate(migrations, start=1):
        connection.execute("BEGIN IMMEDIATE")
        try:
            if _stored_version(connection) < target_version:
                for statement in statements:
                    connection.execute(statement)
                connection.execute(f"PRAGMA user_version = {target_version}")
            connection.commit()
        except BaseException:
            connection.rollback()
            raise


def _stored_version(connection: sqlite3.Connection) -> int:
    (version,) = connection.execute("PRAGMA user_version").fetchone()
    return version
