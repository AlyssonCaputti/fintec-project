"""Medição de tempo, pico de memória e CPU de um processo e dos seus filhos."""

import sys
from pathlib import Path

import pytest

pytest.importorskip(
    "psutil", reason="precisa de requirements/benchmark.lock (make setup-benchmark)"
)

from benchmarks.measurement import run_measured  # noqa: E402

pytestmark = pytest.mark.dbt

ALLOCATED_MEGABYTES = 150
BYTES_PER_MEGABYTE = 1024 * 1024
ALLOCATING_SCRIPT = (
    f"import time; block = b'x' * ({ALLOCATED_MEGABYTES} * {BYTES_PER_MEGABYTE}); time.sleep(0.6)"
)


def test_peak_memory_reflects_what_the_process_allocated(tmp_path: Path) -> None:
    measurement = run_measured([sys.executable, "-c", ALLOCATING_SCRIPT], tmp_path)

    assert measurement.exit_code == 0
    assert measurement.peak_rss_bytes >= 100 * BYTES_PER_MEGABYTE
    assert measurement.wall_seconds >= 0.6


def test_a_child_process_counts_toward_the_peak(tmp_path: Path) -> None:
    launcher = (
        "import subprocess, sys; "
        f"subprocess.run([sys.executable, '-c', \"{ALLOCATING_SCRIPT}\"], check=True)"
    )

    measurement = run_measured([sys.executable, "-c", launcher], tmp_path)

    assert measurement.peak_rss_bytes >= 100 * BYTES_PER_MEGABYTE


def test_exit_code_and_output_are_captured(tmp_path: Path) -> None:
    script = "import sys; print('linha de saída'); sys.stderr.write('falhou'); sys.exit(3)"

    measurement = run_measured([sys.executable, "-c", script], tmp_path)

    assert measurement.exit_code == 3
    assert "linha de saída" in measurement.stdout
    assert "falhou" in measurement.stderr


def test_cpu_time_grows_with_work_done(tmp_path: Path) -> None:
    busy_script = (
        "import time; end = time.perf_counter() + 0.6\nwhile time.perf_counter() < end: pass"
    )

    measurement = run_measured([sys.executable, "-c", busy_script], tmp_path)

    assert measurement.cpu_seconds >= 0.3
