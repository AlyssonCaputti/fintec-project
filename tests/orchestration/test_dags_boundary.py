"""O Airflow só executa CLIs: orchestration/ não importa o pacote finflow (SDD §4.2)."""

import ast
from pathlib import Path

import pytest

DAGS_DIRECTORY = Path(__file__).resolve().parents[2] / "orchestration" / "dags"
DAG_FILES = sorted(DAGS_DIRECTORY.glob("*.py"))


def imported_top_level_modules(source_path: Path) -> set[str]:
    syntax_tree = ast.parse(source_path.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(syntax_tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
        elif isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
    return imported


def test_the_dags_directory_is_not_empty() -> None:
    assert {path.name for path in DAG_FILES} >= {"cvm_daily.py", "cvm_weekly.py", "cvm_backfill.py"}


@pytest.mark.parametrize("source_path", DAG_FILES, ids=lambda path: path.name)
def test_dag_files_do_not_import_finflow(source_path: Path) -> None:
    assert "finflow" not in imported_top_level_modules(source_path)
