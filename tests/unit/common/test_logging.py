import json
import logging

import pytest

from finflow.common.logging import JsonFormatter, configure_logging, get_run_logger


@pytest.fixture
def captured_records(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO)
    return caplog


def test_every_log_line_carries_run_id_and_event_fields(
    captured_records: pytest.LogCaptureFixture,
) -> None:
    logger = get_run_logger("finflow.test", run_id="run-123")

    logger.info("arquivo baixado", fields={"source": "fund_daily_report", "size_bytes": 42})

    formatted_line = JsonFormatter().format(captured_records.records[0])
    log_entry = json.loads(formatted_line)
    assert log_entry["run_id"] == "run-123"
    assert log_entry["source"] == "fund_daily_report"
    assert log_entry["size_bytes"] == 42
    assert log_entry["message"] == "arquivo baixado"
    assert log_entry["level"] == "INFO"


def test_br_run_01_event_fields_cannot_overwrite_run_id(
    captured_records: pytest.LogCaptureFixture,
) -> None:
    logger = get_run_logger("finflow.test", run_id="run-123")

    logger.info("evento", fields={"run_id": "outro"})

    log_entry = json.loads(JsonFormatter().format(captured_records.records[0]))
    assert log_entry["run_id"] == "run-123"


def test_configure_logging_writes_json_to_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")

    get_run_logger("finflow.test", run_id="run-9").info("pronto")

    log_entry = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert log_entry == log_entry | {"run_id": "run-9", "message": "pronto"}


def test_event_fields_cannot_overwrite_reserved_fields(
    captured_records: pytest.LogCaptureFixture,
) -> None:
    logger = get_run_logger("finflow.test", run_id="run-123")

    logger.info("mensagem original", fields={"message": "sobrescrita"})

    log_entry = json.loads(JsonFormatter().format(captured_records.records[0]))
    assert log_entry["message"] == "mensagem original"
