"""A demo roda de ponta a ponta sobre as fixtures e entrega as tabelas da Gold."""

import importlib.util
from pathlib import Path

import pytest

DEMO_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "demo" / "run_demo.py"

pytestmark = pytest.mark.dbt


def test_demo_builds_the_gold_from_fixtures(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    specification = importlib.util.spec_from_file_location("run_demo", DEMO_SCRIPT)
    demo = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(demo)

    exit_code = demo.main(["--output-dir", str(tmp_path)])

    assert exit_code == 0
    assert "fct_fund_monthly_performance:" in capsys.readouterr().out
