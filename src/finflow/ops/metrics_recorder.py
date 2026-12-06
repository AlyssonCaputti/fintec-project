"""Métricas por execução e etapa (ops.pipeline_metrics), append-only como o resto do controle."""

import sqlite3
from collections.abc import Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from finflow.ops.control_database import connect_control_database

MetricValue = int | float

INSERT_METRIC = """
    INSERT INTO pipeline_metrics (run_id, step, metric_name, metric_value, recorded_at)
    VALUES (?, ?, ?, ?, ?)
"""

# Os fatos que extração e Bronze já gravam por run_id viram métricas sem tocar no código delas.
SELECT_EXTRACTION_FACTS = """
    SELECT COUNT(*) AS files_checked,
           SUM(status = 'DOWNLOADED') AS files_downloaded,
           SUM(status = 'SKIPPED_UNCHANGED') AS files_unchanged,
           SUM(status = 'FAILED') AS files_failed,
           COALESCE(SUM(CASE WHEN status = 'DOWNLOADED' THEN size_bytes END), 0)
               AS bytes_downloaded
      FROM source_files
     WHERE run_id = ?
"""

SELECT_BRONZE_FACTS = """
    SELECT COUNT(*) AS bronze_members,
           COALESCE(SUM(CASE WHEN status = 'INGESTED' THEN rows_written END), 0) AS rows_bronze,
           SUM(status = 'QUARANTINED_UNKNOWN_LAYOUT') AS bronze_members_quarantined,
           SUM(status = 'FAILED') AS bronze_members_failed
      FROM bronze_ingestions
     WHERE run_id = ?
"""

SELECT_METRICS_OF_RUN = """
    SELECT metric_name, metric_value
      FROM pipeline_metrics
     WHERE run_id = ? AND step = ?
     ORDER BY metric_id
"""

# Agrupo por (run_id, etapa) e pego o status em pipeline_runs quando a etapa é uma CLI; a
# falha registrada pelo Airflow não tem par lá.
SELECT_RECENT_STEPS = """
    SELECT metrics.run_id,
           metrics.step,
           summary.status,
           MIN(metrics.recorded_at) AS recorded_at
      FROM pipeline_metrics AS metrics
      LEFT JOIN pipeline_run_summary AS summary
        ON summary.run_id = metrics.run_id AND summary.pipeline = metrics.step
     GROUP BY metrics.run_id, metrics.step
     ORDER BY MAX(metrics.metric_id) DESC
     LIMIT ?
"""


@dataclass(frozen=True)
class StepMetrics:
    run_id: str
    step: str
    status: str | None
    recorded_at: str
    metrics: dict[str, MetricValue] = field(default_factory=dict)


class MetricsRecorder:
    """Grava e consulta métricas; cada (run_id, etapa, métrica) é gravada uma vez só."""

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        with self._connect():
            pass

    def record(
        self,
        run_id: str,
        step: str,
        metrics: Mapping[str, MetricValue],
        recorded_at: datetime,
    ) -> None:
        metric_rows = [
            (run_id, step, metric_name, metric_value, recorded_at.isoformat())
            for metric_name, metric_value in metrics.items()
        ]
        with self._connect() as connection:
            connection.executemany(INSERT_METRIC, metric_rows)

    def control_facts_of_run(self, run_id: str) -> dict[str, MetricValue]:
        """Contagens de source_files e bronze_ingestions da execução; vazio se não tocou neles."""
        facts: dict[str, MetricValue] = {}
        with self._connect() as connection:
            for query in (SELECT_EXTRACTION_FACTS, SELECT_BRONZE_FACTS):
                facts.update(_facts_when_present(connection, query, run_id))
        return facts

    def metrics_of_step(self, run_id: str, step: str) -> dict[str, MetricValue]:
        with self._connect() as connection:
            rows = connection.execute(SELECT_METRICS_OF_RUN, (run_id, step)).fetchall()
        return dict(rows)

    def recent_steps(self, limit: int) -> list[StepMetrics]:
        with self._connect() as connection:
            rows = connection.execute(SELECT_RECENT_STEPS, (limit,)).fetchall()
        return [
            StepMetrics(run_id, step, status, recorded_at, self.metrics_of_step(run_id, step))
            for run_id, step, status, recorded_at in rows
        ]

    def _connect(self) -> AbstractContextManager[sqlite3.Connection]:
        return connect_control_database(self._database_path)


def _facts_when_present(
    connection: sqlite3.Connection, query: str, run_id: str
) -> dict[str, MetricValue]:
    cursor = connection.execute(query, (run_id,))
    names = [column[0] for column in cursor.description]
    values = cursor.fetchone()
    # A primeira coluna é a contagem de linhas: zero quer dizer que a etapa não é esta.
    if not values[0]:
        return {}
    return dict(zip(names, values, strict=True))
