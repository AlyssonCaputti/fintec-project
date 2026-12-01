from pathlib import Path

import pytest

from finflow.common.config import load_settings
from finflow.common.errors import ConfigurationError

VALID_CONFIG = """
data_directory: data
http:
  timeout_seconds: 10
  max_attempts: 3
  backoff_base_seconds: 0.5
  backoff_max_seconds: 5
  pause_between_requests_seconds: 0
  user_agent: "test-agent"
spark:
  app_name: finflow-test
  master: "local[1]"
  options:
    spark.sql.shuffle.partitions: 2
    spark.ui.enabled: false
"""


@pytest.fixture
def config_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("FINFLOW_CONFIG_DIR", str(tmp_path))
    monkeypatch.delenv("FINFLOW_DATA_DIR", raising=False)
    monkeypatch.delenv("FINFLOW_ENV", raising=False)
    return tmp_path


def test_loads_settings_from_environment_yaml(config_directory: Path) -> None:
    (config_directory / "test.yaml").write_text(VALID_CONFIG, encoding="utf-8")

    settings = load_settings("test")

    assert settings.data_directory == Path("data")
    assert settings.http.max_attempts == 3
    assert settings.control_database_path == Path("data/ops/control.sqlite3")
    assert settings.lakehouse_directory == Path("data/lakehouse")


def test_spark_options_are_read_as_text(config_directory: Path) -> None:
    (config_directory / "test.yaml").write_text(VALID_CONFIG, encoding="utf-8")

    settings = load_settings("test")

    assert settings.spark.master == "local[1]"
    assert settings.spark.options == {
        "spark.sql.shuffle.partitions": "2",
        "spark.ui.enabled": "false",
    }


def test_data_directory_can_be_overridden_by_environment_variable(
    config_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (config_directory / "test.yaml").write_text(VALID_CONFIG, encoding="utf-8")
    monkeypatch.setenv("FINFLOW_DATA_DIR", "/srv/finflow")

    settings = load_settings("test")

    assert settings.data_directory == Path("/srv/finflow")


def test_empty_data_directory_variable_falls_back_to_yaml(
    config_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (config_directory / "test.yaml").write_text(VALID_CONFIG, encoding="utf-8")
    monkeypatch.setenv("FINFLOW_DATA_DIR", "")

    settings = load_settings("test")

    assert settings.data_directory == Path("data")


@pytest.mark.parametrize("unsafe_name", ["../secrets", "Prod", "dev/test", ""])
def test_environment_name_cannot_escape_config_directory(
    config_directory: Path, monkeypatch: pytest.MonkeyPatch, unsafe_name: str
) -> None:
    monkeypatch.setenv("FINFLOW_ENV", unsafe_name)

    with pytest.raises(ConfigurationError):
        load_settings(unsafe_name or None)


def test_missing_config_file_raises_configuration_error(config_directory: Path) -> None:
    with pytest.raises(ConfigurationError, match="não encontrado"):
        load_settings("missing")


def test_incomplete_config_raises_configuration_error(config_directory: Path) -> None:
    (config_directory / "broken.yaml").write_text("data_directory: data\n", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="inválida"):
        load_settings("broken")


PINNED_JAR_CONFIG = (
    VALID_CONFIG
    + """  delta_jars:
    - url: https://repo.example.test/delta-storage-3.2.1.jar
      sha256: 4dcc179fc4076bda5060a4038f979c53e1f5916cf04971e28f9441db390763c7
"""
)


def test_spark_without_pinned_jars_has_none(config_directory: Path) -> None:
    (config_directory / "test.yaml").write_text(VALID_CONFIG, encoding="utf-8")

    settings = load_settings("test")

    assert settings.spark.delta_jars == ()
    assert settings.spark.jar_directory == Path("data/jars")


def test_pinned_jars_are_read_from_the_spark_section(config_directory: Path) -> None:
    (config_directory / "test.yaml").write_text(PINNED_JAR_CONFIG, encoding="utf-8")

    settings = load_settings("test")

    (pinned_jar,) = settings.spark.delta_jars
    assert pinned_jar.file_name == "delta-storage-3.2.1.jar"
    assert pinned_jar.sha256.startswith("4dcc179f")


def test_pinned_jar_without_hash_is_a_configuration_error(config_directory: Path) -> None:
    broken_config = VALID_CONFIG + "  delta_jars:\n    - url: https://repo.example.test/a.jar\n"
    (config_directory / "test.yaml").write_text(broken_config, encoding="utf-8")

    with pytest.raises(ConfigurationError, match="inválida"):
        load_settings("test")


def test_development_config_pins_the_delta_jars() -> None:
    settings = load_settings("development")

    assert {jar.file_name for jar in settings.spark.delta_jars} == {
        "delta-spark_2.12-3.2.1.jar",
        "delta-storage-3.2.1.jar",
    }
