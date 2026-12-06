import sqlite3
from pathlib import Path

import pytest

from finflow.common.errors import ConfigurationError
from finflow.ops.control_database import (
    BUSY_TIMEOUT_VARIABLE,
    CURRENT_SCHEMA_VERSION,
    DEFAULT_BUSY_TIMEOUT_MS,
    connect_control_database,
    migrate,
)
from finflow.ops.control_schema import BASELINE, RETENTION_PURGES
from finflow.ops.source_file_registry import SourceFileRegistry

EXPECTED_TABLES = {
    "source_files",
    "bronze_ingestions",
    "silver_consumptions",
    "pipeline_runs",
    "retention_purges",
    "pipeline_metrics",
}


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


def scalar(database_path: Path, query: str) -> object:
    connection = sqlite3.connect(database_path)
    try:
        return connection.execute(query).fetchone()[0]
    finally:
        connection.close()


def table_names(database_path: Path) -> set[str]:
    connection = sqlite3.connect(database_path)
    try:
        rows = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    finally:
        connection.close()
    return {name for (name,) in rows}


def test_new_database_is_created_at_the_current_version(database_path: Path) -> None:
    with connect_control_database(database_path):
        pass

    assert scalar(database_path, "PRAGMA user_version") == CURRENT_SCHEMA_VERSION
    assert table_names(database_path) >= EXPECTED_TABLES


def test_connection_uses_write_ahead_logging(database_path: Path) -> None:
    with connect_control_database(database_path) as connection:
        (journal_mode,) = connection.execute("PRAGMA journal_mode").fetchone()

    assert journal_mode == "wal"


def test_busy_timeout_has_a_default(database_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(BUSY_TIMEOUT_VARIABLE, raising=False)

    with connect_control_database(database_path) as connection:
        (busy_timeout,) = connection.execute("PRAGMA busy_timeout").fetchone()

    assert busy_timeout == DEFAULT_BUSY_TIMEOUT_MS


def test_busy_timeout_comes_from_the_environment(
    database_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(BUSY_TIMEOUT_VARIABLE, "1234")

    with connect_control_database(database_path) as connection:
        (busy_timeout,) = connection.execute("PRAGMA busy_timeout").fetchone()

    assert busy_timeout == 1234


@pytest.mark.parametrize("invalid_value", ["abc", "-1", "1.5"])
def test_invalid_busy_timeout_is_a_configuration_error(
    database_path: Path, monkeypatch: pytest.MonkeyPatch, invalid_value: str
) -> None:
    monkeypatch.setenv(BUSY_TIMEOUT_VARIABLE, invalid_value)

    with (
        pytest.raises(ConfigurationError, match=BUSY_TIMEOUT_VARIABLE),
        connect_control_database(database_path),
    ):
        pass


def test_empty_busy_timeout_variable_falls_back_to_the_default(
    database_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(BUSY_TIMEOUT_VARIABLE, "")

    with connect_control_database(database_path) as connection:
        (busy_timeout,) = connection.execute("PRAGMA busy_timeout").fetchone()

    assert busy_timeout == DEFAULT_BUSY_TIMEOUT_MS


def test_database_from_before_versioning_is_adopted_without_losing_rows(
    database_path: Path,
) -> None:
    # Banco criado antes das migrações: user_version 0, mas com as tabelas e dados.
    SourceFileRegistry(database_path)
    legacy = sqlite3.connect(database_path)
    legacy.execute("PRAGMA user_version = 0")
    legacy.execute(
        "INSERT INTO source_files (run_id, source, competence, url, status, checked_at) "
        "VALUES ('run-1', 'fund_daily_report', '2026-10', 'https://example.test/a.zip', "
        "'FAILED', '2026-11-29T12:00:00+00:00')"
    )
    legacy.commit()
    legacy.close()

    with connect_control_database(database_path):
        pass

    assert scalar(database_path, "PRAGMA user_version") == CURRENT_SCHEMA_VERSION
    assert scalar(database_path, "SELECT COUNT(*) FROM source_files") == 1


def test_reopening_is_idempotent(database_path: Path) -> None:
    with connect_control_database(database_path):
        pass
    with connect_control_database(database_path):
        pass

    assert scalar(database_path, "PRAGMA user_version") == CURRENT_SCHEMA_VERSION


def test_database_from_a_newer_version_is_refused(database_path: Path) -> None:
    with connect_control_database(database_path):
        pass
    newer = sqlite3.connect(database_path)
    newer.execute(f"PRAGMA user_version = {CURRENT_SCHEMA_VERSION + 1}")
    newer.commit()
    newer.close()

    with (
        pytest.raises(ConfigurationError, match="mais novo"),
        connect_control_database(database_path),
    ):
        pass


def test_append_only_triggers_survive_migration(database_path: Path) -> None:
    with connect_control_database(database_path) as connection:
        connection.execute(
            "INSERT INTO pipeline_runs (run_id, pipeline, event, status, trigger, parameters, "
            "recorded_at) VALUES ('run-1', 'extract', 'run_started', 'RUNNING', 'manual', '{}', "
            "'2026-11-29T09:00:00+00:00')"
        )

    with connect_control_database(database_path) as connection:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("UPDATE pipeline_runs SET pipeline = 'bronze'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("DELETE FROM pipeline_runs")


def test_migrations_are_applied_in_order_and_only_the_missing_ones(tmp_path: Path) -> None:
    database_path = tmp_path / "plain.sqlite3"
    connection = sqlite3.connect(database_path)
    first = ("CREATE TABLE first_step (id INTEGER)",)
    second = ("CREATE TABLE second_step (id INTEGER)",)

    migrate(connection, (first,))
    assert connection.execute("PRAGMA user_version").fetchone() == (1,)
    migrate(connection, (first, second))
    assert connection.execute("PRAGMA user_version").fetchone() == (2,)
    connection.close()

    assert {"first_step", "second_step"} <= table_names(database_path)


def test_failed_migration_leaves_the_previous_version_intact(tmp_path: Path) -> None:
    database_path = tmp_path / "plain.sqlite3"
    connection = sqlite3.connect(database_path)
    good = ("CREATE TABLE good_step (id INTEGER)",)
    broken = ("CREATE TABLE half_done (id INTEGER)", "CREATE TABLE half_done (id INTEGER)")
    migrate(connection, (good,))

    with pytest.raises(sqlite3.OperationalError):
        migrate(connection, (good, broken))
    connection.close()

    assert scalar(database_path, "PRAGMA user_version") == 1
    assert "half_done" not in table_names(database_path)


def test_database_from_the_previous_version_gains_pipeline_metrics(database_path: Path) -> None:
    database_path.parent.mkdir(parents=True)
    previous = sqlite3.connect(database_path)
    migrate(previous, (BASELINE, RETENTION_PURGES))
    previous.close()

    with connect_control_database(database_path):
        pass

    assert scalar(database_path, "PRAGMA user_version") == CURRENT_SCHEMA_VERSION
    assert "pipeline_metrics" in table_names(database_path)
