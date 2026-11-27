"""Roda o dbt como um processo, com projeto, export e warehouse apontados para pastas de teste."""

import json
import os
import subprocess  # noqa: S404 - o único alvo é o interpretador atual rodando o dbt
import sys
from dataclasses import dataclass
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIRECTORY = REPOSITORY_ROOT / "dbt"
DBT_ENTRY_POINT = "import sys; from dbt.cli.main import cli; sys.exit(cli())"
FAILURE_OUTPUT_TAIL_LINES = 40


class DbtRunError(Exception):
    """O dbt terminou com erro; a mensagem leva o fim da saída para diagnóstico."""


@dataclass(frozen=True)
class DbtWorkspace:
    """Onde um teste lê o export, grava o warehouse e guarda os artefatos do dbt."""

    export_directory: Path
    warehouse_path: Path
    target_directory: Path
    log_directory: Path
    dbt_vars: dict[str, float] | None = None

    def environment(self) -> dict[str, str]:
        return {
            **os.environ,
            "FINFLOW_EXPORT_DIR": self.export_directory.as_posix(),
            "FINFLOW_WAREHOUSE_PATH": self.warehouse_path.as_posix(),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }


def run_dbt(workspace: DbtWorkspace, *arguments: str) -> str:
    """Executa `dbt <argumentos>` e devolve a saída; erro de execução vira DbtRunError."""
    command = [
        sys.executable,
        "-c",
        DBT_ENTRY_POINT,
        *arguments,
        "--project-dir",
        str(DBT_PROJECT_DIRECTORY),
        "--profiles-dir",
        str(DBT_PROJECT_DIRECTORY),
        "--target-path",
        str(workspace.target_directory),
        "--log-path",
        str(workspace.log_directory),
    ]
    if workspace.dbt_vars:
        command.extend(["--vars", json.dumps(workspace.dbt_vars)])
    completed = subprocess.run(  # noqa: S603 - argumentos fixos montados aqui
        command,
        env=workspace.environment(),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        output_tail = "\n".join(completed.stdout.splitlines()[-FAILURE_OUTPUT_TAIL_LINES:])
        raise DbtRunError(
            f"dbt {' '.join(arguments)} saiu com {completed.returncode}:\n{output_tail}"
        )
    return completed.stdout
