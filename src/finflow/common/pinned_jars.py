"""Jars do Delta baixados com SHA-256 fixado na configuração: o que diverge nunca é usado."""

from collections.abc import Callable, Sequence
from pathlib import Path

import httpx

from finflow.common.config import PinnedJar
from finflow.common.errors import JarChecksumError
from finflow.common.hashing import sha256_of_file

JarDownloader = Callable[[str, Path], None]
DOWNLOAD_TIMEOUT_SECONDS = 120.0
CHUNK_SIZE_BYTES = 1024 * 1024


def ensure_verified_jars(
    pinned_jars: Sequence[PinnedJar],
    jar_directory: Path,
    download: JarDownloader | None = None,
) -> list[Path]:
    """Devolve os caminhos locais dos jars, baixando os que faltam e conferindo todos.

    Jar já no cache com hash diferente levanta erro em vez de ser rebaixado em silêncio: pode ser
    adulteração ou disco corrompido, e quem decide apagar é a pessoa.
    """
    fetch = download or download_jar
    jar_directory.mkdir(parents=True, exist_ok=True)
    return [_ensure_verified(pinned_jar, jar_directory, fetch) for pinned_jar in pinned_jars]


def download_jar(url: str, destination: Path) -> None:
    with httpx.stream(
        "GET", url, timeout=DOWNLOAD_TIMEOUT_SECONDS, follow_redirects=True
    ) as response:
        response.raise_for_status()
        with destination.open("wb") as destination_file:
            for chunk in response.iter_bytes(CHUNK_SIZE_BYTES):
                destination_file.write(chunk)


def _ensure_verified(pinned_jar: PinnedJar, jar_directory: Path, download: JarDownloader) -> Path:
    jar_path = jar_directory / pinned_jar.file_name
    if jar_path.exists():
        _verify(pinned_jar, jar_path)
        return jar_path
    # O download vai para um arquivo parcial: jar_path só passa a existir já verificado.
    partial_path = jar_path.with_name(f"{jar_path.name}.part")
    try:
        download(pinned_jar.url, partial_path)
        _verify(pinned_jar, partial_path)
        partial_path.replace(jar_path)
    finally:
        partial_path.unlink(missing_ok=True)
    return jar_path


def _verify(pinned_jar: PinnedJar, jar_path: Path) -> None:
    actual_sha256 = sha256_of_file(jar_path)
    if actual_sha256 != pinned_jar.sha256.lower():
        raise JarChecksumError(pinned_jar.url, pinned_jar.sha256.lower(), actual_sha256)
