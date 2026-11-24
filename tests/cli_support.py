"""Apoio aos testes de CLI: ambiente de dados isolado e leitura do log JSON."""

import json
from pathlib import Path
from typing import Any

import pytest


def use_isolated_data_directory(monkeypatch: pytest.MonkeyPatch, data_directory: Path) -> None:
    monkeypatch.setenv("FINFLOW_DATA_DIR", str(data_directory))
    monkeypatch.delenv("FINFLOW_ENV", raising=False)


def json_log_entries(stderr_text: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in stderr_text.splitlines() if line.strip()]
