"""Configuração lida de configs/<ambiente>.yaml, com sobrescrita por variáveis de ambiente."""

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from finflow.common.errors import ConfigurationError

DEFAULT_ENVIRONMENT = "development"
ENVIRONMENT_VARIABLE = "FINFLOW_ENV"
CONFIG_DIRECTORY_VARIABLE = "FINFLOW_CONFIG_DIR"
DATA_DIRECTORY_VARIABLE = "FINFLOW_DATA_DIR"
DEFAULT_CONFIG_DIRECTORY = Path("configs")
ENVIRONMENT_NAME_PATTERN = re.compile(r"[a-z0-9_-]+")


@dataclass(frozen=True)
class HttpSettings:
    timeout_seconds: float
    max_attempts: int
    backoff_base_seconds: float
    backoff_max_seconds: float
    pause_between_requests_seconds: float
    user_agent: str


@dataclass(frozen=True)
class Settings:
    environment: str
    data_directory: Path
    http: HttpSettings

    @property
    def landing_directory(self) -> Path:
        return self.data_directory / "landing"

    @property
    def control_database_path(self) -> Path:
        return self.data_directory / "ops" / "control.sqlite3"


def load_settings(environment: str | None = None) -> Settings:
    selected_environment = environment or os.environ.get(ENVIRONMENT_VARIABLE, DEFAULT_ENVIRONMENT)
    if not ENVIRONMENT_NAME_PATTERN.fullmatch(selected_environment):
        raise ConfigurationError(f"nome de ambiente inválido: {selected_environment!r}")
    config_directory = Path(os.environ.get(CONFIG_DIRECTORY_VARIABLE, DEFAULT_CONFIG_DIRECTORY))
    config_path = config_directory / f"{selected_environment}.yaml"
    if not config_path.is_file():
        raise ConfigurationError(f"arquivo de configuração não encontrado: {config_path}")

    raw_config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    return _build_settings(selected_environment, raw_config)


def _build_settings(environment: str, raw_config: dict[str, Any]) -> Settings:
    try:
        # Variável vazia (comum ao exportar o .env) cai no YAML, e não no diretório corrente.
        data_directory = Path(
            os.environ.get(DATA_DIRECTORY_VARIABLE) or raw_config["data_directory"]
        )
        http_settings = HttpSettings(**raw_config["http"])
    except (KeyError, TypeError) as error:
        raise ConfigurationError(f"configuração inválida para '{environment}': {error}") from error
    return Settings(environment=environment, data_directory=data_directory, http=http_settings)
