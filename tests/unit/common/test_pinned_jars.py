import hashlib
from pathlib import Path

import pytest

from finflow.common.config import PinnedJar
from finflow.common.errors import ConfigurationError, JarChecksumError
from finflow.common.pinned_jars import ensure_verified_jars

JAR_BYTES = b"conteudo do jar"
JAR_SHA256 = hashlib.sha256(JAR_BYTES).hexdigest()
JAR_URL = "https://repo.example.test/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar"


class FakeDownloader:
    def __init__(self, content: bytes) -> None:
        self.content = content
        self.requested_urls: list[str] = []

    def __call__(self, url: str, destination: Path) -> None:
        self.requested_urls.append(url)
        destination.write_bytes(self.content)


@pytest.fixture
def jar_directory(tmp_path: Path) -> Path:
    return tmp_path / "jars"


def test_downloads_and_verifies_a_missing_jar(jar_directory: Path) -> None:
    downloader = FakeDownloader(JAR_BYTES)

    paths = ensure_verified_jars([PinnedJar(JAR_URL, JAR_SHA256)], jar_directory, downloader)

    assert paths == [jar_directory / "delta-storage-3.2.1.jar"]
    assert paths[0].read_bytes() == JAR_BYTES
    assert downloader.requested_urls == [JAR_URL]


def test_cached_jar_with_matching_hash_is_not_downloaded_again(jar_directory: Path) -> None:
    jar_directory.mkdir()
    (jar_directory / "delta-storage-3.2.1.jar").write_bytes(JAR_BYTES)
    downloader = FakeDownloader(b"outro conteudo")

    paths = ensure_verified_jars([PinnedJar(JAR_URL, JAR_SHA256)], jar_directory, downloader)

    assert paths[0].read_bytes() == JAR_BYTES
    assert downloader.requested_urls == []


def test_downloaded_jar_with_different_hash_fails_and_leaves_nothing_behind(
    jar_directory: Path,
) -> None:
    downloader = FakeDownloader(b"jar adulterado")

    with pytest.raises(JarChecksumError) as raised:
        ensure_verified_jars([PinnedJar(JAR_URL, JAR_SHA256)], jar_directory, downloader)

    assert JAR_URL in str(raised.value)
    assert JAR_SHA256 in str(raised.value)
    assert hashlib.sha256(b"jar adulterado").hexdigest() in str(raised.value)
    assert list(jar_directory.iterdir()) == []


def test_cached_jar_with_different_hash_fails_instead_of_being_replaced(
    jar_directory: Path,
) -> None:
    jar_directory.mkdir()
    cached_jar = jar_directory / "delta-storage-3.2.1.jar"
    cached_jar.write_bytes(b"jar adulterado")
    downloader = FakeDownloader(JAR_BYTES)

    with pytest.raises(JarChecksumError):
        ensure_verified_jars([PinnedJar(JAR_URL, JAR_SHA256)], jar_directory, downloader)

    assert cached_jar.read_bytes() == b"jar adulterado"
    assert downloader.requested_urls == []


def test_hash_comparison_ignores_case(jar_directory: Path) -> None:
    pinned_jar = PinnedJar(JAR_URL, JAR_SHA256.upper())

    paths = ensure_verified_jars([pinned_jar], jar_directory, FakeDownloader(JAR_BYTES))

    assert len(paths) == 1


def test_pinned_jar_rejects_a_malformed_hash() -> None:
    with pytest.raises(ConfigurationError, match="sha256"):
        PinnedJar(JAR_URL, "nao-e-um-hash")


def test_pinned_jar_rejects_a_url_without_file_name() -> None:
    with pytest.raises(ConfigurationError, match="url"):
        PinnedJar("https://repo.example.test/", JAR_SHA256)
