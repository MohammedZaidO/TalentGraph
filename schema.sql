CREATE TABLE IF NOT EXISTS events (source text NOT NULL, id text NOT NULL, actor_id bigint NOT NULL, login text NOT NULL, repo text NOT NULL, kind text NOT NULL, occurred timestamptz NOT NULL, PRIMARY KEY(source,id));
CREATE INDEX IF NOT EXISTS events_actor ON events(source,actor_id);
CREATE INDEX IF NOT EXISTS events_time ON events(source,occurred);
CREATE TABLE IF NOT EXISTS runs (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, source text NOT NULL, batch text NOT NULL, started timestamptz DEFAULT now(), ended timestamptz, status text NOT NULL, received integer DEFAULT 0, inserted integer DEFAULT 0, rejected integer DEFAULT 0, error text);
CREATE UNIQUE INDEX IF NOT EXISTS runs_batch_success ON runs(source,batch) WHERE status='success';
CREATE OR REPLACE VIEW developers AS SELECT source,actor_id,(array_agg(login ORDER BY occurred DESC,id DESC))[1] AS login,count(*) AS events,count(DISTINCT repo) AS repositories,max(occurred) AS last_seen FROM events GROUP BY source,actor_id;

CREATE TABLE IF NOT EXISTS rejected_records (run_id bigint REFERENCES runs(id), record_number integer NOT NULL, reason text NOT NULL, PRIMARY KEY(run_id,record_number));
CREATE OR REPLACE VIEW run_health AS SELECT id,source,batch,status,received,inserted,rejected,CASE WHEN status='success' THEN received-inserted-rejected END AS duplicates, EXTRACT(EPOCH FROM ended-started)::double precision AS duration_seconds, CASE WHEN status='success' AND ended>started THEN received/EXTRACT(EPOCH FROM ended-started)::double precision END AS events_per_second FROM runs;

ALTER TABLE runs ADD COLUMN IF NOT EXISTS duplicate_count integer;
ALTER TABLE events ADD COLUMN IF NOT EXISTS run_id bigint REFERENCES runs(id);
CREATE INDEX IF NOT EXISTS events_run_id ON events(run_id);
CREATE TABLE IF NOT EXISTS duplicate_records (
 run_id bigint NOT NULL REFERENCES runs(id),
 record_number integer NOT NULL,
 event_id text NOT NULL,
 PRIMARY KEY(run_id,record_number)
);
CREATE OR REPLACE VIEW batch_quality AS
SELECT r.id,r.source,r.batch,r.status,r.received,r.inserted,r.rejected,r.duplicate_count,
 e.total AS actual_inserted,j.total AS actual_rejected,d.total AS actual_duplicates,
 CASE WHEN r.status='failed' THEN 'FAIL'
 WHEN r.status<>'success' OR r.duplicate_count IS NULL THEN 'WARN'
 WHEN r.received<>r.inserted+r.rejected+r.duplicate_count
 OR r.inserted<>e.total OR r.rejected<>j.total OR r.duplicate_count<>d.total THEN 'FAIL'
 WHEN r.rejected>0 OR r.received=0 THEN 'WARN' ELSE 'PASS' END AS quality_status
FROM runs r
CROSS JOIN LATERAL (SELECT count(*) total FROM events WHERE run_id=r.id AND source=r.source) e
CROSS JOIN LATERAL (SELECT count(*) total FROM rejected_records WHERE run_id=r.id) j
CROSS JOIN LATERAL (SELECT count(*) total FROM duplicate_records WHERE run_id=r.id) d;

-- TalentGraph 2.2 additive schema extensions
CREATE INDEX IF NOT EXISTS events_source_repo ON events(source, repo);
CREATE INDEX IF NOT EXISTS events_source_kind_occurred ON events(source, kind, occurred DESC);
CREATE INDEX IF NOT EXISTS runs_source_id_desc ON runs(source, id DESC);

CREATE TABLE IF NOT EXISTS schema_contracts (
    contract_name text NOT NULL,
    version text NOT NULL,
    schema_hash text NOT NULL,
    definition jsonb NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (contract_name, version)
);

CREATE TABLE IF NOT EXISTS quarantine_records (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES runs(id),
    source text NOT NULL,
    batch text NOT NULL,
    record_number integer NOT NULL,
    reason text NOT NULL,
    contract_version text NOT NULL DEFAULT 'v2.2',
    raw_hash text,
    sanitized_payload jsonb,
    quarantined_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    resolution text NOT NULL DEFAULT 'pending',
    UNIQUE (run_id, record_number)
);
CREATE INDEX IF NOT EXISTS quarantine_source_time ON quarantine_records(source, quarantined_at DESC);
CREATE INDEX IF NOT EXISTS quarantine_source_resolution ON quarantine_records(source, resolution);

CREATE TABLE IF NOT EXISTS ingestion_manifests (
    run_id bigint PRIMARY KEY REFERENCES runs(id),
    source text NOT NULL,
    batch text NOT NULL,
    pipeline_version text NOT NULL,
    contract_name text NOT NULL,
    contract_version text NOT NULL,
    contract_hash text NOT NULL,
    source_uri text,
    input_sha256 text,
    ingestion_mode text NOT NULL DEFAULT 'bulk_copy',
    replayed_from_run_id bigint REFERENCES runs(id),
    parameters jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS manifests_source_created ON ingestion_manifests(source, created_at DESC);

CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
    source text NOT NULL,
    stream_key text NOT NULL,
    last_batch text NOT NULL,
    last_run_id bigint REFERENCES runs(id),
    watermark_ts timestamptz,
    records_committed bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, stream_key)
);

CREATE TABLE IF NOT EXISTS audit_log (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_time timestamptz NOT NULL DEFAULT now(),
    action text NOT NULL,
    source text,
    batch text,
    run_id bigint REFERENCES runs(id),
    actor text NOT NULL DEFAULT 'system',
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS audit_source_time ON audit_log(source, event_time DESC);
CREATE INDEX IF NOT EXISTS audit_run_id ON audit_log(run_id);

CREATE TABLE IF NOT EXISTS orchestration_runs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    flow_name text NOT NULL,
    flow_run_id text,
    source text NOT NULL,
    status text NOT NULL,
    batches_attempted integer NOT NULL DEFAULT 0,
    batches_succeeded integer NOT NULL DEFAULT 0,
    batches_failed integer NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    summary jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS orchestration_source_started ON orchestration_runs(source, started_at DESC);

CREATE OR REPLACE VIEW batch_lineage AS
SELECT
    bq.id AS run_id,
    bq.source,
    bq.batch,
    bq.status,
    bq.quality_status,
    bq.received,
    bq.inserted,
    bq.rejected,
    bq.duplicate_count,
    bq.actual_inserted,
    bq.actual_rejected,
    bq.actual_duplicates,
    r.started,
    r.ended,
    r.error,
    m.pipeline_version,
    m.contract_name,
    m.contract_version,
    m.contract_hash,
    m.source_uri,
    m.input_sha256,
    m.ingestion_mode,
    m.replayed_from_run_id,
    m.parameters,
    COALESCE(q.quarantined_count, 0) AS quarantined_count
FROM batch_quality bq
JOIN runs r ON r.id = bq.id
LEFT JOIN ingestion_manifests m ON m.run_id = bq.id
LEFT JOIN LATERAL (
    SELECT count(*) AS quarantined_count FROM quarantine_records WHERE run_id = bq.id
) q ON true;

CREATE OR REPLACE VIEW technology_trends AS
SELECT
    source,
    CASE
        WHEN repo ~* '(^|[/\-_.])(python|py|pytorch|tensorflow|scikit|pandas|fastapi|django|flask|ml|ai|llm|transformers|langchain)([/\-_.]|$)' THEN 'Python / AI-ML'
        WHEN repo ~* '(^|[/\-_.])(ts|typescript|js|javascript|react|next|vue|svelte|node|angular|vite|deno|bun)([/\-_.]|$)' THEN 'TypeScript / JS'
        WHEN repo ~* '(^|[/\-_.])(rust|cargo|tokio|wasm)([/\-_.]|$)' THEN 'Rust / Systems'
        WHEN repo ~* '(^|[/\-_.])(go|golang|k8s|kubernetes|docker|helm|terraform|prometheus|grafana|cilium)([/\-_.]|$)' THEN 'Go / Cloud-Native'
        WHEN repo ~* '(^|[/\-_.])(sql|postgres|dbt|airflow|spark|kafka|flink|clickhouse|duckdb|prefect|dagster|iceberg|data)([/\-_.]|$)' THEN 'Data Engineering'
        WHEN repo ~* '(^|[/\-_.])(java|kotlin|spring|scala|gradle|maven)([/\-_.]|$)' THEN 'JVM / Enterprise'
        WHEN repo ~* '(^|[/\-_.])(cpp|c\+\+|cmake|llvm|cuda|kernel|linux)([/\-_.]|$)' THEN 'C / C++ / Low-Level'
        WHEN source = 'demo' AND repo LIKE 'demo/repo-%' THEN 'Synthetic Repo Pool'
        ELSE 'General / Unclassified'
    END AS ecosystem,
    count(*) AS events,
    count(DISTINCT actor_id) AS developers,
    count(DISTINCT repo) AS repositories,
    max(occurred) AS last_seen
FROM events
GROUP BY 1, 2;

CREATE TABLE IF NOT EXISTS recovery_requests (
 source text NOT NULL, batch text NOT NULL, request_key text NOT NULL,
 fingerprint text NOT NULL, result jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(source,batch,request_key)
);
