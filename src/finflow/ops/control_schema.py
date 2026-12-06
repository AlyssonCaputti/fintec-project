"""Esquema versionado do banco de controle (ADR-0003).

Cada migração é uma lista de instruções SQL e vale para sempre como está: nunca se edita uma
migração já publicada, só se acrescenta outra no fim de MIGRATIONS. A versão do banco é o número
de migrações aplicadas (PRAGMA user_version). Os valores dos CHECK ficam literais de propósito:
uma migração não pode mudar porque um enum do código mudou.
"""

# Migração 1: o esquema de antes do versionamento. Usa IF NOT EXISTS para adotar sem perdas um
# banco criado pelas versões anteriores, que está em user_version 0 mas já tem estas tabelas.
BASELINE = (
    """
    CREATE TABLE IF NOT EXISTS source_files (
        check_id       INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id         TEXT NOT NULL,
        source         TEXT NOT NULL,
        competence     TEXT NOT NULL,
        url            TEXT NOT NULL,
        status         TEXT NOT NULL CHECK (
                           status IN ('DOWNLOADED', 'SKIPPED_UNCHANGED', 'NOT_PUBLISHED', 'FAILED')
                       ),
        sha256         TEXT,
        etag           TEXT,
        last_modified  TEXT,
        size_bytes     INTEGER,
        landing_path   TEXT,
        error_message  TEXT,
        checked_at     TEXT NOT NULL,
        CHECK (
            status NOT IN ('DOWNLOADED', 'SKIPPED_UNCHANGED')
            OR (sha256 IS NOT NULL AND landing_path IS NOT NULL)
        )
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_source_files_lookup
        ON source_files (source, competence, status, check_id)
    """,
    # Append-only de verdade, como bronze_ingestions e pipeline_runs (ADR-0003).
    """
    CREATE TRIGGER IF NOT EXISTS source_files_no_update
    BEFORE UPDATE ON source_files
    BEGIN SELECT RAISE(ABORT, 'source_files é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS source_files_no_delete
    BEFORE DELETE ON source_files
    BEGIN SELECT RAISE(ABORT, 'source_files é append-only'); END
    """,
    # "Os dados de ontem chegaram?" numa consulta. Verificação bem-sucedida = a fonte
    # respondeu e o conteúdo está na landing (novo ou igual ao anterior). O Last-Modified é o
    # da competência mais recente, porque é ela que a fonte republica todo dia.
    """
    CREATE VIEW IF NOT EXISTS source_freshness AS
    WITH successful_checks AS (
        SELECT check_id, source, competence, status, last_modified, checked_at
          FROM source_files
         WHERE status IN ('DOWNLOADED', 'SKIPPED_UNCHANGED')
    ),
    checks_per_source AS (
        SELECT source,
               MAX(competence) AS latest_competence,
               MAX(checked_at) AS last_successful_check_at,
               MAX(CASE WHEN status = 'DOWNLOADED' THEN checked_at END) AS last_download_at
          FROM successful_checks
         GROUP BY source
    )
    SELECT per_source.source,
           per_source.latest_competence,
           (SELECT newest.last_modified
              FROM successful_checks AS newest
             WHERE newest.source = per_source.source
               AND newest.competence = per_source.latest_competence
             ORDER BY newest.check_id DESC
             LIMIT 1) AS last_source_modified,
           per_source.last_successful_check_at,
           ROUND((julianday('now') - julianday(per_source.last_successful_check_at)) * 24, 1)
               AS hours_since_successful_check,
           per_source.last_download_at
      FROM checks_per_source AS per_source
    """,
    """
    CREATE TABLE IF NOT EXISTS bronze_ingestions (
        ingestion_id        INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        source              TEXT NOT NULL,
        competence          TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        csv_member          TEXT,
        layout              TEXT,
        status              TEXT NOT NULL
                            CHECK (status IN ('INGESTED', 'QUARANTINED_UNKNOWN_LAYOUT', 'FAILED')),
        rows_read           INTEGER,
        rows_written        INTEGER,
        error_message       TEXT,
        started_at          TEXT NOT NULL,
        finished_at         TEXT NOT NULL,
        CHECK (csv_member IS NOT NULL OR status = 'FAILED'),
        CHECK (status <> 'INGESTED' OR (layout IS NOT NULL AND rows_written IS NOT NULL)),
        CHECK (status = 'INGESTED' OR error_message IS NOT NULL)
    )
    """,
    # Um CSV de uma versão só pode ficar INGESTED uma vez (SDD §7.3).
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_ingestions_ingested_member
        ON bronze_ingestions (source_file_sha256, csv_member)
        WHERE status = 'INGESTED'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_bronze_ingestions_version
        ON bronze_ingestions (source_file_sha256, status)
    """,
    # Append-only de verdade: o próprio banco recusa UPDATE e DELETE.
    """
    CREATE TRIGGER IF NOT EXISTS bronze_ingestions_no_update
    BEFORE UPDATE ON bronze_ingestions
    BEGIN SELECT RAISE(ABORT, 'bronze_ingestions é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS bronze_ingestions_no_delete
    BEFORE DELETE ON bronze_ingestions
    BEGIN SELECT RAISE(ABORT, 'bronze_ingestions é append-only'); END
    """,
    """
    CREATE TABLE IF NOT EXISTS silver_consumptions (
        consumption_id      INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        entity              TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        csv_member          TEXT NOT NULL,
        bronze_partition    TEXT NOT NULL,
        consumed_at         TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_silver_consumptions_member
        ON silver_consumptions (entity, source_file_sha256, csv_member)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS silver_consumptions_no_update
    BEFORE UPDATE ON silver_consumptions
    BEGIN SELECT RAISE(ABORT, 'silver_consumptions é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS silver_consumptions_no_delete
    BEFORE DELETE ON silver_consumptions
    BEGIN SELECT RAISE(ABORT, 'silver_consumptions é append-only'); END
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id       TEXT NOT NULL,
        pipeline     TEXT NOT NULL,
        event        TEXT NOT NULL CHECK (event IN ('run_started', 'run_finished')),
        status       TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'PARTIAL', 'FAILED')),
        trigger      TEXT CHECK (trigger IN ('manual', 'schedule', 'backfill')),
        parameters   TEXT,
        recorded_at  TEXT NOT NULL,
        CHECK ((event = 'run_started') = (status = 'RUNNING')),
        CHECK (event <> 'run_started' OR (trigger IS NOT NULL AND parameters IS NOT NULL))
    )
    """,
    # Cada execução começa e termina uma vez só.
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_pipeline_runs_event
        ON pipeline_runs (run_id, event)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_runs_no_update
    BEFORE UPDATE ON pipeline_runs
    BEGIN SELECT RAISE(ABORT, 'pipeline_runs é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_runs_no_delete
    BEFORE DELETE ON pipeline_runs
    BEGIN SELECT RAISE(ABORT, 'pipeline_runs é append-only'); END
    """,
    # O estado da execução é derivado dos eventos, nunca atualizado no lugar (SDD §5.2).
    # RUNNING sem fim e com a trava livre = execução que morreu no meio.
    """
    CREATE VIEW IF NOT EXISTS pipeline_run_summary AS
    SELECT started.run_id,
           started.pipeline,
           started.trigger,
           started.parameters,
           COALESCE(finished.status, 'RUNNING') AS status,
           started.recorded_at AS started_at,
           finished.recorded_at AS finished_at
      FROM pipeline_runs AS started
      LEFT JOIN pipeline_runs AS finished
        ON finished.run_id = started.run_id AND finished.event = 'run_finished'
     WHERE started.event = 'run_started'
    """,
)

# Migração 2: fatos de expurgo dos snapshots brutos do cadastro (ADR-0006).
RETENTION_PURGES = (
    """
    CREATE TABLE IF NOT EXISTS retention_purges (
        purge_id            INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        source              TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        snapshot_date       TEXT NOT NULL,
        landing_path        TEXT NOT NULL,
        reason              TEXT NOT NULL,
        purged_at           TEXT NOT NULL
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_retention_purges_version
        ON retention_purges (source_file_sha256)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS retention_purges_no_update
    BEFORE UPDATE ON retention_purges
    BEGIN SELECT RAISE(ABORT, 'retention_purges é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS retention_purges_no_delete
    BEFORE DELETE ON retention_purges
    BEGIN SELECT RAISE(ABORT, 'retention_purges é append-only'); END
    """,
)

# Migração 3: métricas por execução e etapa (SPEC §9). NUMERIC guarda contagem como inteiro e
# duração como real, sem converter tudo para float.
PIPELINE_METRICS = (
    """
    CREATE TABLE IF NOT EXISTS pipeline_metrics (
        metric_id     INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id        TEXT NOT NULL,
        step          TEXT NOT NULL,
        metric_name   TEXT NOT NULL,
        metric_value  NUMERIC NOT NULL,
        recorded_at   TEXT NOT NULL
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_pipeline_metrics_metric
        ON pipeline_metrics (run_id, step, metric_name)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_metrics_no_update
    BEFORE UPDATE ON pipeline_metrics
    BEGIN SELECT RAISE(ABORT, 'pipeline_metrics é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_metrics_no_delete
    BEFORE DELETE ON pipeline_metrics
    BEGIN SELECT RAISE(ABORT, 'pipeline_metrics é append-only'); END
    """,
)

MIGRATIONS = (BASELINE, RETENTION_PURGES, PIPELINE_METRICS)
