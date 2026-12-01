"""Fluxo completo do benchmark com o DuckDB sobre as fixtures: evidência bruta e resumo."""

import json
from pathlib import Path

import pytest

pytest.importorskip("duckdb", reason="precisa de requirements/dbt.lock (make setup-dbt)")
pytest.importorskip("psutil", reason="precisa de requirements/benchmark.lock")

from benchmarks.run_benchmark import main  # noqa: E402

pytestmark = pytest.mark.dbt

FIXTURES_DIRECTORY = Path(__file__).resolve().parents[1] / "fixtures" / "bronze"
REPETITIONS = 2


@pytest.fixture
def series_directory(tmp_path: Path) -> Path:
    exit_code = main(
        [
            "--engine",
            "duckdb",
            "--input-dir",
            str(FIXTURES_DIRECTORY),
            "--competences",
            "1",
            "3",
            "--repetitions",
            str(REPETITIONS),
            "--label",
            "teste",
            "--results-dir",
            str(tmp_path),
        ]
    )
    assert exit_code == 0
    return tmp_path / "teste"


def test_one_raw_file_per_repetition_and_volume(series_directory: Path) -> None:
    raw_names = sorted(path.name for path in (series_directory / "raw").glob("*.json"))

    assert raw_names == [
        "duckdb-c1-r1.json",
        "duckdb-c1-r2.json",
        "duckdb-c3-r1.json",
        "duckdb-c3-r2.json",
    ]


def test_raw_file_records_measurements_hardware_and_result(series_directory: Path) -> None:
    raw_record = json.loads((series_directory / "raw" / "duckdb-c3-r1.json").read_text("utf-8"))

    assert raw_record["exit_code"] == 0
    assert raw_record["wall_seconds"] > 0
    assert raw_record["peak_rss_bytes"] > 0
    assert raw_record["hardware"]["total_ram_gb"] > 0
    assert raw_record["result"]["engine"] == "duckdb"
    assert raw_record["result"]["configuration"]["memory_limit"]


def test_summary_has_one_group_per_volume(series_directory: Path) -> None:
    summary = json.loads((series_directory / "summary.json").read_text("utf-8"))

    assert [group["competence_count"] for group in summary["groups"]] == [1, 3]
    assert all(group["successful_runs"] == REPETITIONS for group in summary["groups"])
    assert (series_directory / "summary.md").read_text("utf-8").startswith("| engine")


def test_a_failing_run_is_recorded_and_makes_the_exit_code_nonzero(tmp_path: Path) -> None:
    exit_code = main(
        [
            "--engine",
            "duckdb",
            "--input-dir",
            str(FIXTURES_DIRECTORY),
            "--competences",
            "99",
            "--repetitions",
            "1",
            "--label",
            "falha",
            "--results-dir",
            str(tmp_path),
        ]
    )

    raw_record = json.loads((tmp_path / "falha" / "raw" / "duckdb-c99-r1.json").read_text("utf-8"))
    assert exit_code == 1
    assert raw_record["exit_code"] != 0
    assert "BenchmarkInputError" in raw_record["stderr_tail"]
