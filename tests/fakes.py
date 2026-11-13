"""Servidor HTTP falso para os testes de extração rodarem sem rede."""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass, field

import httpx

from finflow.common.config import HttpSettings

FAST_HTTP_SETTINGS = HttpSettings(
    timeout_seconds=5,
    max_attempts=3,
    backoff_base_seconds=1.0,
    backoff_max_seconds=4.0,
    pause_between_requests_seconds=0,
    user_agent="finflow-tests",
)

ResponseFactory = Callable[[httpx.Request], httpx.Response]


def sha256_of(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


@dataclass
class FakeFileServer:
    """Serve arquivos por URL com ETag e responde 304 quando o cliente já tem a versão."""

    files_by_url: dict[str, bytes] = field(default_factory=dict)
    etags_by_url: dict[str, str] = field(default_factory=dict)
    scripted_responses: dict[str, list[ResponseFactory]] = field(default_factory=dict)
    received_requests: list[httpx.Request] = field(default_factory=list)

    def publish(self, url: str, content: bytes, etag: str) -> None:
        self.files_by_url[url] = content
        self.etags_by_url[url] = etag

    def fail_next_requests(self, url: str, *response_factories: ResponseFactory) -> None:
        self.scripted_responses.setdefault(url, []).extend(response_factories)

    def client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self._handle))

    def requests_to(self, url: str) -> int:
        return sum(1 for request in self.received_requests if str(request.url) == url)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.received_requests.append(request)
        url = str(request.url)
        pending_failures = self.scripted_responses.get(url)
        if pending_failures:
            return pending_failures.pop(0)(request)
        if url not in self.files_by_url:
            return httpx.Response(404)
        etag = self.etags_by_url[url]
        if request.headers.get("if-none-match") == etag:
            return httpx.Response(304, headers={"etag": etag})
        return httpx.Response(
            200,
            content=self.files_by_url[url],
            headers={"etag": etag, "last-modified": "Sat, 28 Nov 2026 03:54:59 GMT"},
        )


def server_error(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(503)


def rate_limited(retry_after: str | bytes) -> ResponseFactory:
    def respond(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"retry-after": retry_after})

    return respond


def connection_drop(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("conexão recusada", request=request)


def truncated_body(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, headers={"content-length": "1000"}, content=b"incompleto")


def corrupted_gzip_body(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, headers={"content-encoding": "gzip"}, content=b"isto nao e gzip")


def malformed_content_length(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, headers={"content-length": "abc"}, content=b"qualquer")


def unexpected_redirect(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(302, headers={"location": "https://example.test/outro"})
