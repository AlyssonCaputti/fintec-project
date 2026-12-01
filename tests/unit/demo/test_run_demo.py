"""Partes puras do script da demo; o fluxo completo roda em tests/dbt_project/test_demo.py."""

import importlib.util
from pathlib import Path
from types import ModuleType

DEMO_SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "demo" / "run_demo.py"


def load_demo_module() -> ModuleType:
    specification = importlib.util.spec_from_file_location("run_demo", DEMO_SCRIPT)
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_summary_lists_every_table_with_its_row_count() -> None:
    demo = load_demo_module()

    summary = demo.format_summary({"dim_fund": 18, "fct_fund_daily": 261}, Path("warehouse.duckdb"))

    assert "  dim_fund: 18" in summary
    assert "  fct_fund_daily: 261" in summary
    assert "warehouse.duckdb" in summary


def test_workspace_paths_are_inside_the_output_directory(tmp_path: Path) -> None:
    demo = load_demo_module()

    workspace = demo.build_demo_workspace(tmp_path)

    assert workspace.export_directory == (tmp_path / "export").resolve()
    assert workspace.warehouse_path == (tmp_path / "warehouse" / "finflow.duckdb").resolve()


def test_reset_removes_the_previous_run_but_keeps_other_files(tmp_path: Path) -> None:
    demo = load_demo_module()
    workspace = demo.build_demo_workspace(tmp_path)
    workspace.export_directory.mkdir(parents=True)
    (workspace.export_directory / "old.parquet").write_text("old", encoding="utf-8")
    keep_file = tmp_path / "notes.txt"
    keep_file.write_text("keep", encoding="utf-8")

    demo.reset_workspace(workspace)

    assert not workspace.export_directory.exists()
    assert workspace.warehouse_path.parent.is_dir()
    assert keep_file.exists()
