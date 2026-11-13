"""Download HTTP com requisição condicional, retry com backoff e verificação de integridade."""

import hashlib
import os
import random
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from http import HTTPStatus
from pathlib import Path

import httpx

from finflow.common.config import HttpSettings
from finflow.common.errors import (
    DownloadFailedError,
    RetriesExhaustedError,
    SourceUnavailableError,
)

CHUNK_SIZE_BYTES = 1024 * 1024
# isdigit() aceitaria "²"; aqui só dígitos ASCII.
RETRY_AFTER_SECONDS_PATTERN = re.compile(r"[0-9]+")
RETRYABLE_STATUS_CODES = frozenset(
    {
        HTTPStatus.TOO_MANY_REQUESTS,
        HTTPStatus.INTERNAL_SERVER_ERROR,
        HTTPStatus.BAD_GATEWAY,
        HTTPStatus.SERVICE_UNAVAILABLE,
        HTTPStatus.GATEWAY_TIMEOUT,
    }
)


class DownloadKind(StrEnum):
    DOWNLOADED = "DOWNLOADED"
    NOT_MODIFIED = "NOT_MODIFIED"
    NOT_FOUND = "NOT_FOUND"


@dataclass(frozen=True)
class ConditionalRequest:
    etag: str | None = None
    last_modified: str | None = None

    def as_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.etag:
            headers["If-None-Match"] = self.etag
        if self.last_modified:
            headers["If-Modified-Since"] = self.last_modified
        return headers


@dataclass(frozen=True)
class DownloadOutcome:
    kind: DownloadKind
    sha256: str | None = None
    size_bytes: int | None = None
    etag: str | None = None
    last_modified: str | None = None


class _RetryableDownloadError(Exception):
    """Falha transitória: vale tentar de novo."""

    def __init__(self, message: str, retry_after_seconds: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class HttpDownloader:
    def __init__(
        self,
        client: httpx.Client,
        settings: HttpSettings,
        sleep: Callable[[float], None] = time.sleep,
        random_fraction: Callable[[], float] = random.random,
    ) -> None:
        self._client = client
        self._settings = settings
        self._sleep = sleep
        self._random_fraction = random_fraction

    def download(
        self, url: str, destination_path: Path, conditional: ConditionalRequest
    ) -> DownloadOutcome:
        """Baixa para destination_path. Cada tentativa recomeça o arquivo do zero (BR-SRC-04)."""
        last_error_message = ""
        for attempt_number in range(1, self._settings.max_attempts + 1):
            try:
                return self._attempt_download(url, destination_path, conditional)
            except _RetryableDownloadError as error:
                last_error_message = str(error)
                if attempt_number < self._settings.max_attempts:
                    self._sleep(self._wait_seconds(attempt_number, error.retry_after_seconds))
        raise RetriesExhaustedError(url, self._settings.max_attempts, last_error_message)

    def _attempt_download(
        self, url: str, destination_path: Path, conditional: ConditionalRequest
    ) -> DownloadOutcome:
        try:
            with self._client.stream("GET", url, headers=conditional.as_headers()) as response:
                return self._handle_response(response, url, destination_path)
        except httpx.TransportError as error:
            raise _RetryableDownloadError(f"{type(error).__name__}: {error}") from error
        except httpx.HTTPError as error:
            # Gzip corrompido, redirecionamento em loop: tentar de novo não resolve.
            raise DownloadFailedError(url, f"{type(error).__name__}: {error}") from error

    def _handle_response(
        self, response: httpx.Response, url: str, destination_path: Path
    ) -> DownloadOutcome:
        if response.status_code == HTTPStatus.NOT_MODIFIED:
            return DownloadOutcome(
                kind=DownloadKind.NOT_MODIFIED,
                etag=response.headers.get("etag"),
                last_modified=response.headers.get("last-modified"),
            )
        if response.status_code == HTTPStatus.NOT_FOUND:
            return DownloadOutcome(kind=DownloadKind.NOT_FOUND)
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise _RetryableDownloadError(
                f"HTTP {response.status_code}",
                retry_after_seconds=_parse_retry_after(response.headers.get("retry-after")),
            )
        # Só 2xx vira versão; um 3xx ou 206 nunca pode ser gravado como arquivo válido.
        if not response.is_success:
            raise SourceUnavailableError(url, response.status_code)

        sha256, size_bytes = _stream_to_file(response, destination_path)
        return DownloadOutcome(
            kind=DownloadKind.DOWNLOADED,
            sha256=sha256,
            size_bytes=size_bytes,
            etag=response.headers.get("etag"),
            last_modified=response.headers.get("last-modified"),
        )

    def _wait_seconds(self, attempt_number: int, retry_after_seconds: float | None) -> float:
        backoff_seconds = self._backoff_delay_seconds(attempt_number)
        if retry_after_seconds is None:
            return backoff_seconds
        # Respeito o pedido do servidor, mas sem esperar além do teto configurado.
        return max(backoff_seconds, min(retry_after_seconds, self._settings.backoff_max_seconds))

    def _backoff_delay_seconds(self, attempt_number: int) -> float:
        exponential_delay = self._settings.backoff_base_seconds * 2 ** (attempt_number - 1)
        capped_delay = min(exponential_delay, self._settings.backoff_max_seconds)
        # Metade fixa e metade aleatória: evita que várias execuções tentem no mesmo instante.
        return capped_delay / 2 + self._random_fraction() * capped_delay / 2


def _parse_retry_after(header_value: str | None) -> float | None:
    # Só trato o formato em segundos; a forma com data HTTP cai no backoff normal.
    if header_value is None or not RETRY_AFTER_SECONDS_PATTERN.fullmatch(header_value.strip()):
        return None
    return float(header_value.strip())


def _stream_to_file(response: httpx.Response, destination_path: Path) -> tuple[str, int]:
    content_hash = hashlib.sha256()
    size_bytes = 0
    with destination_path.open("wb") as destination_file:
        for chunk in response.iter_bytes(CHUNK_SIZE_BYTES):
            destination_file.write(chunk)
            content_hash.update(chunk)
            size_bytes += len(chunk)
        # Garante os bytes no disco antes do rename; sem isso uma queda de energia
        # pode deixar o arquivo final vazio.
        destination_file.flush()
        os.fsync(destination_file.fileno())
    _ensure_complete_transfer(response, size_bytes)
    return content_hash.hexdigest(), size_bytes


def _ensure_complete_transfer(response: httpx.Response, decoded_size_bytes: int) -> None:
    # Se a conexão cair sem erro de transporte, o Content-Length denuncia o arquivo truncado.
    declared_length = response.headers.get("content-length")
    if declared_length is None:
        return
    if not declared_length.isdigit():
        raise _RetryableDownloadError(f"Content-Length inválido: {declared_length!r}")
    # Com gzip o Content-Length é do corpo comprimido, então comparo com os bytes brutos.
    is_compressed = "content-encoding" in response.headers
    received_bytes = response.num_bytes_downloaded if is_compressed else decoded_size_bytes
    if int(declared_length) != received_bytes:
        raise _RetryableDownloadError(
            f"download incompleto: {received_bytes} de {declared_length} bytes"
        )
