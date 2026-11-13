from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from finflow.common.errors import (
    DownloadFailedError,
    RetriesExhaustedError,
    SourceUnavailableError,
)
from finflow.extract.http_downloader import ConditionalRequest, DownloadKind, HttpDownloader
from tests.fakes import (
    FAST_HTTP_SETTINGS,
    FakeFileServer,
    connection_drop,
    corrupted_gzip_body,
    malformed_content_length,
    rate_limited,
    server_error,
    sha256_of,
    truncated_body,
    unexpected_redirect,
)

FILE_URL = "https://example.test/inf_diario_fi_202610.zip"
FILE_CONTENT = b"conteudo do arquivo"


@pytest.fixture
def file_server() -> FakeFileServer:
    server = FakeFileServer()
    server.publish(FILE_URL, FILE_CONTENT, etag='"v1"')
    return server


@pytest.fixture
def recorded_sleeps() -> list[float]:
    return []


@pytest.fixture
def downloader(file_server: FakeFileServer, recorded_sleeps: list[float]) -> HttpDownloader:
    return HttpDownloader(
        file_server.client(),
        FAST_HTTP_SETTINGS,
        sleep=recorded_sleeps.append,
        random_fraction=lambda: 0.0,
    )


def test_downloads_file_and_reports_checksum(downloader: HttpDownloader, tmp_path: Path) -> None:
    destination_path = tmp_path / "file.part"

    outcome = downloader.download(FILE_URL, destination_path, ConditionalRequest())

    assert outcome.kind is DownloadKind.DOWNLOADED
    assert outcome.sha256 == sha256_of(FILE_CONTENT)
    assert outcome.size_bytes == len(FILE_CONTENT)
    assert outcome.etag == '"v1"'
    assert destination_path.read_bytes() == FILE_CONTENT


def test_br_src_02_known_etag_returns_not_modified(
    downloader: HttpDownloader, tmp_path: Path
) -> None:
    outcome = downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest(etag='"v1"'))

    assert outcome.kind is DownloadKind.NOT_MODIFIED


def test_br_src_04_missing_file_is_reported_not_raised(
    downloader: HttpDownloader, tmp_path: Path
) -> None:
    outcome = downloader.download(
        "https://example.test/inf_diario_fi_203001.zip", tmp_path / "f.part", ConditionalRequest()
    )

    assert outcome.kind is DownloadKind.NOT_FOUND


def test_br_src_04_transient_failures_are_retried_with_backoff(
    downloader: HttpDownloader,
    file_server: FakeFileServer,
    recorded_sleeps: list[float],
    tmp_path: Path,
) -> None:
    file_server.fail_next_requests(FILE_URL, server_error, connection_drop)

    outcome = downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())

    assert outcome.kind is DownloadKind.DOWNLOADED
    assert file_server.requests_to(FILE_URL) == 3
    assert recorded_sleeps == [0.5, 1.0]


def test_br_src_04_gives_up_after_max_attempts(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, server_error, server_error, server_error)

    with pytest.raises(RetriesExhaustedError, match="HTTP 503"):
        downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())


def test_br_src_04_client_errors_are_not_retried(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, lambda _request: httpx.Response(403))

    with pytest.raises(SourceUnavailableError):
        downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())
    assert file_server.requests_to(FILE_URL) == 1


def test_br_src_03_truncated_transfer_is_retried_and_file_rewritten(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, truncated_body)
    destination_path = tmp_path / "file.part"

    outcome = downloader.download(FILE_URL, destination_path, ConditionalRequest())

    assert outcome.sha256 == sha256_of(FILE_CONTENT)
    assert destination_path.read_bytes() == FILE_CONTENT


def test_br_src_04_backoff_is_capped(file_server: FakeFileServer, tmp_path: Path) -> None:
    recorded_sleeps: list[float] = []
    many_attempts_settings = replace(FAST_HTTP_SETTINGS, max_attempts=6)
    downloader = HttpDownloader(
        file_server.client(),
        many_attempts_settings,
        sleep=recorded_sleeps.append,
        random_fraction=lambda: 1.0,
    )
    file_server.fail_next_requests(FILE_URL, *[server_error] * 5)

    downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())

    assert recorded_sleeps == [1.0, 2.0, 4.0, 4.0, 4.0]


@pytest.mark.parametrize(
    ("retry_after", "expected_sleep"),
    [
        ("3", 3.0),  # pedido do servidor maior que o backoff
        ("600", 4.0),  # limitado pelo teto configurado
        ("Wed, 21 Oct 2026 07:28:00 GMT", 0.5),  # formato de data cai no backoff
        (b"\xb2", 0.5),  # "²" em latin-1: dígito Unicode, mas não é número de segundos
    ],
)
def test_br_src_04_retry_after_is_respected_within_cap(
    downloader: HttpDownloader,
    file_server: FakeFileServer,
    recorded_sleeps: list[float],
    tmp_path: Path,
    retry_after: str | bytes,
    expected_sleep: float,
) -> None:
    file_server.fail_next_requests(FILE_URL, rate_limited(retry_after))

    downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())

    assert recorded_sleeps == [expected_sleep]


def test_not_modified_carries_fresh_validators(downloader: HttpDownloader, tmp_path: Path) -> None:
    outcome = downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest(etag='"v1"'))

    assert outcome.etag == '"v1"'


def test_br_run_02_corrupted_body_raises_domain_error_without_retry(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, corrupted_gzip_body)

    with pytest.raises(DownloadFailedError, match="DecodingError"):
        downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())
    assert file_server.requests_to(FILE_URL) == 1


def test_redirect_is_never_saved_as_a_version(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, unexpected_redirect)

    with pytest.raises(SourceUnavailableError, match="302"):
        downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())


def test_malformed_content_length_is_treated_as_incomplete_transfer(
    downloader: HttpDownloader, file_server: FakeFileServer, tmp_path: Path
) -> None:
    file_server.fail_next_requests(FILE_URL, malformed_content_length)

    outcome = downloader.download(FILE_URL, tmp_path / "file.part", ConditionalRequest())

    assert outcome.sha256 == sha256_of(FILE_CONTENT)
    assert file_server.requests_to(FILE_URL) == 2
