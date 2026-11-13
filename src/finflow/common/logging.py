"""Logs estruturados em JSON, sempre carregando o run_id da execução."""

import json
import logging
import sys
from collections.abc import Mapping, MutableMapping
from datetime import UTC, datetime
from typing import Any

RESERVED_FIELD_NAMES = frozenset({"timestamp", "level", "logger", "message"})


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_entry: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        context_fields = getattr(record, "context", {})
        log_entry.update(
            {key: value for key, value in context_fields.items() if key not in RESERVED_FIELD_NAMES}
        )
        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)
        # Escape ASCII: acento chega intacto em qualquer console ou agregador, inclusive no Windows.
        return json.dumps(log_entry, ensure_ascii=True, default=str)


class RunLogger(logging.LoggerAdapter):
    """Anexa o run_id e campos extras a cada linha de log."""

    def __init__(self, logger: logging.Logger, run_id: str) -> None:
        super().__init__(logger, {"run_id": run_id})

    def process(
        self, msg: Any, kwargs: MutableMapping[str, Any]
    ) -> tuple[Any, MutableMapping[str, Any]]:
        event_fields: Mapping[str, Any] = kwargs.pop("fields", {})
        # O run_id da execução vem por último para nenhum evento conseguir trocá-lo (BR-RUN-01).
        kwargs["extra"] = {"context": {**event_fields, **self.extra}}
        return msg, kwargs


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter())
    root_logger = logging.getLogger()
    root_logger.handlers = [handler]
    root_logger.setLevel(level)


def get_run_logger(name: str, run_id: str) -> RunLogger:
    return RunLogger(logging.getLogger(name), run_id)
