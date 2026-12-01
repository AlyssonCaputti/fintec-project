"""Mede tempo, pico de memória e CPU de um comando e de toda a sua árvore de processos."""

import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import psutil

DEFAULT_SAMPLE_INTERVAL_SECONDS = 0.05


@dataclass(frozen=True)
class ProcessMeasurement:
    exit_code: int
    wall_seconds: float
    peak_rss_bytes: int
    cpu_seconds: float
    stdout: str
    stderr: str


def run_measured(
    command: Sequence[str],
    working_directory: Path,
    sample_interval_seconds: float = DEFAULT_SAMPLE_INTERVAL_SECONDS,
) -> ProcessMeasurement:
    """Roda o comando amostrando a memória residente somada da árvore de processos.

    O pico é o máximo das amostras: um pico mais curto que o intervalo pode passar despercebido.
    """
    with tempfile.TemporaryFile("w+") as stdout_file, tempfile.TemporaryFile("w+") as stderr_file:
        started_at = time.perf_counter()
        process = psutil.Popen(  # noqa: S603
            command, cwd=working_directory, stdout=stdout_file, stderr=stderr_file, text=True
        )
        peak_rss_bytes, cpu_seconds = _sample_until_exit(process, sample_interval_seconds)
        exit_code = process.wait()
        wall_seconds = time.perf_counter() - started_at
        return ProcessMeasurement(
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            peak_rss_bytes=peak_rss_bytes,
            cpu_seconds=cpu_seconds,
            stdout=_read_all(stdout_file),
            stderr=_read_all(stderr_file),
        )


def _sample_until_exit(process: psutil.Popen, interval_seconds: float) -> tuple[int, float]:
    peak_rss_bytes = 0
    # Guardo o maior tempo de CPU visto de cada processo, porque os filhos somem ao terminar.
    cpu_seconds_by_pid: dict[int, float] = {}
    while process.poll() is None:
        tree = _process_tree(process)
        peak_rss_bytes = max(peak_rss_bytes, _tree_rss_bytes(tree))
        _record_cpu_seconds(tree, cpu_seconds_by_pid)
        time.sleep(interval_seconds)
    return peak_rss_bytes, sum(cpu_seconds_by_pid.values())


def _process_tree(process: psutil.Process) -> list[psutil.Process]:
    try:
        return [process, *process.children(recursive=True)]
    except psutil.NoSuchProcess:
        return []


def _tree_rss_bytes(tree: list[psutil.Process]) -> int:
    total_rss_bytes = 0
    for member in tree:
        try:
            total_rss_bytes += member.memory_info().rss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue  # terminou entre listar e medir; o próximo ciclo reflete isso
    return total_rss_bytes


def _record_cpu_seconds(tree: list[psutil.Process], cpu_seconds_by_pid: dict[int, float]) -> None:
    for member in tree:
        try:
            times = member.cpu_times()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
        cpu_seconds_by_pid[member.pid] = times.user + times.system


def _read_all(file_handle: TextIO) -> str:
    file_handle.seek(0)
    return file_handle.read()
