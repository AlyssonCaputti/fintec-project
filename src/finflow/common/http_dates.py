"""Data HTTP (RFC 7231) do Last-Modified guardada pela extração."""

from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

from finflow.common.errors import InvalidLastModifiedError


def parse_last_modified(last_modified: str | None) -> datetime | None:
    """Converte a data HTTP guardada pela extração em instante UTC."""
    if last_modified is None:
        return None
    try:
        published_at = parsedate_to_datetime(last_modified)
    except (TypeError, ValueError) as error:
        raise InvalidLastModifiedError(
            f"Last-Modified fora do formato HTTP: {last_modified!r}"
        ) from error
    if published_at.tzinfo is None:
        # "-0000" na data HTTP quer dizer UTC sem fuso declarado; o email.utils devolve ingênuo.
        return published_at.replace(tzinfo=UTC)
    return published_at.astimezone(UTC)
