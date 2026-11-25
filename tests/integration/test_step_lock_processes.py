"""BR-RUN-04 com processos de verdade: a trava é do sistema operacional, não do objeto."""

import os
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode
from finflow.common.errors import AnotherRunInProgressError
from finflow.ops.step_lock import StepLock
from tests.cli_support import json_log_entries

PROJECT_DIRECTORY = Path(__file__).resolve().parents[2]
PROCESS_TIMEOUT_SECONDS = 60
# Medi ~15 ms entre o kill e a liberação no Windows; o prazo só evita teste instável.
RELEASE_AFTER_CRASH_DEADLINE_SECONDS = 5.0
RETRY_INTERVAL_SECONDS = 0.01
HELD_SIGNAL = "trava pega"
# Processo que pega a trava, avisa pelo stdout e só solta quando o stdin fecha.
LOCK_HOLDER_SCRIPT = f"""
import sys
from pathlib import Path
from finflow.ops.step_lock import StepLock

with StepLock(Path(sys.argv[1]), sys.argv[2]):
    sys.stdout.write("{HELD_SIGNAL}\\n")
    sys.stdout.flush()
    sys.stdin.read()
"""


class LockHolderProcess:
    def __init__(self, lock_directory: Path, step_name: str) -> None:
        self._process = subprocess.Popen(  # noqa: S603 - executável e argumentos são do teste
            [sys.executable, "-c", LOCK_HOLDER_SCRIPT, str(lock_directory), step_name],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert self._process.stdout is not None
        assert self._process.stdout.readline().strip() == HELD_SIGNAL

    def finish(self) -> None:
        self._process.communicate(input="", timeout=PROCESS_TIMEOUT_SECONDS)

    def crash(self) -> None:
        self._process.kill()
        self._process.wait(timeout=PROCESS_TIMEOUT_SECONDS)


@pytest.fixture
def lock_directory(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "locks"


@pytest.fixture
def extraction_holder(lock_directory: Path) -> Iterator[LockHolderProcess]:
    holder = LockHolderProcess(lock_directory, "extract")
    yield holder
    holder.crash()


def run_cli(
    module_name: str, arguments: list[str], data_directory: Path
) -> subprocess.CompletedProcess[str]:
    environment = {**os.environ, "FINFLOW_DATA_DIR": str(data_directory)}
    environment.pop("FINFLOW_ENV", None)
    return subprocess.run(  # noqa: S603 - executável e argumentos são do teste
        [sys.executable, "-m", module_name, *arguments],
        cwd=PROJECT_DIRECTORY,
        env=environment,
        capture_output=True,
        text=True,
        timeout=PROCESS_TIMEOUT_SECONDS,
        check=False,
    )


def test_lock_held_by_another_process_is_refused(
    extraction_holder: LockHolderProcess, lock_directory: Path
) -> None:
    with pytest.raises(AnotherRunInProgressError):
        StepLock(lock_directory, "extract").acquire()


def test_lock_is_free_after_the_other_process_finishes(lock_directory: Path) -> None:
    holder = LockHolderProcess(lock_directory, "extract")

    holder.finish()

    with StepLock(lock_directory, "extract") as step_lock:
        assert step_lock.is_held


def acquire_within_deadline(step_lock: StepLock, deadline_seconds: float) -> None:
    # O Windows solta o lock de um processo morto de forma assíncrona, logo depois do kill.
    deadline = time.monotonic() + deadline_seconds
    while True:
        try:
            step_lock.acquire()
            return
        except AnotherRunInProgressError:
            if time.monotonic() > deadline:
                raise
            time.sleep(RETRY_INTERVAL_SECONDS)


def test_lock_of_a_killed_process_is_not_left_stale(lock_directory: Path) -> None:
    holder = LockHolderProcess(lock_directory, "extract")

    holder.crash()

    step_lock = StepLock(lock_directory, "extract")
    acquire_within_deadline(step_lock, RELEASE_AFTER_CRASH_DEADLINE_SECONDS)
    assert step_lock.is_held
    step_lock.release()


def test_second_extraction_exits_with_four_and_keeps_the_download_in_progress(
    extraction_holder: LockHolderProcess, tmp_path: Path
) -> None:
    incoming_directory = tmp_path / "landing" / ".incoming"
    incoming_directory.mkdir(parents=True)
    download_in_progress = incoming_directory / "download-da-outra-execucao.part"
    download_in_progress.write_bytes(b"parcial")

    completed = run_cli("finflow.extract", ["--mode", "daily"], tmp_path)

    assert completed.returncode == ExitCode.ANOTHER_RUN_IN_PROGRESS
    assert download_in_progress.exists()
    assert not (tmp_path / "ops" / "control.sqlite3").exists()
    (log_entry,) = json_log_entries(completed.stderr)
    assert log_entry["level"] == "WARNING"
    assert "outra execução de extract" in log_entry["message"]


def test_second_bronze_exits_with_four(lock_directory: Path, tmp_path: Path) -> None:
    holder = LockHolderProcess(lock_directory, "bronze")
    try:
        completed = run_cli("finflow.bronze", [], tmp_path)
    finally:
        holder.finish()

    assert completed.returncode == ExitCode.ANOTHER_RUN_IN_PROGRESS
    assert "outra execu" in completed.stderr
    assert not (tmp_path / "ops" / "control.sqlite3").exists()
