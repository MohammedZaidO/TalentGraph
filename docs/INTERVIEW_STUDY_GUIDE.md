# TalentGraph 2.2 — Technical Interview Study Guide

This guide explains the architecture, database internals, reliability guarantees, and engineering trade-offs behind every major component of TalentGraph 2.2.

---

## 1. System Overview & Architectural Philosophy

**Problem:** Ingest high-volume public developer activity streams (GH Archive hourly `.json.gz` dumps, ~130k+ events/hour) into a relational warehouse with strong data quality guarantees, zero silent data loss, exact auditability, controlled failure recovery, and low-latency analytical serving — using only open-source tooling.

**Core Design Principles:**
- **Correctness before throughput:** Every batch is reconciled independently (`batch_quality`) so recorded run counters can never silently drift from physical table rows.
- **Additive schema evolution:** Every 2.2 table/column/index is introduced with `IF NOT EXISTS` so existing 2.1 deployments upgrade without downtime or data loss.
- **Separation of namespaces:** Synthetic (`demo`) and public (`github`) records are partitioned by composite primary key `(source, id)` and never mixed in queries or UI.

---

## 2. Efficient PostgreSQL Ingestion: Bulk `COPY` + Staging CTE Anti-Join

**Why TalentGraph 2.1 was slower:** 2.1 executed one `INSERT INTO events ... ON CONFLICT DO NOTHING` per record (10,000+ client-server round trips per batch).

**How 2.2 solves it (`pipeline.py`):**
1. Creates two transaction-scoped temporary tables (`ON COMMIT DROP`): `_stg_events` and `_stg_rejected`.
2. Streams incoming records in bounded chunks (`chunk_size=10,000`), keeping peak Python heap flat (~4–5 MB even for 137k events) while simultaneously computing a streaming SHA-256 `input_sha256` digest.
3. Flushes valid and rejected rows using PostgreSQL's binary/text `COPY ... FROM STDIN` protocol (via `psycopg3` `cursor.copy()`), eliminating per-row parse/plan/round-trip overhead.
4. Executes a single set-based CTE to merge `_stg_events` into `events` AND capture exact duplicates into `duplicate_records`:

```sql
WITH ranked AS (
    SELECT record_number, id, actor_id, login, repo, kind, occurred,
           row_number() OVER (PARTITION BY id ORDER BY record_number) AS rn
    FROM _stg_events
),
inserted_rows AS (
    INSERT INTO events(source, id, actor_id, login, repo, kind, occurred, run_id)
    SELECT %s, id, actor_id, login, repo, kind, occurred, %s
    FROM ranked WHERE rn = 1
    ON CONFLICT (source, id) DO NOTHING
    RETURNING id
),
dup_rows AS (
    INSERT INTO duplicate_records(run_id, record_number, event_id)
    SELECT %s, r.record_number, r.id
    FROM ranked r
    LEFT JOIN inserted_rows ins ON ins.id = r.id AND r.rn = 1
    WHERE ins.id IS NULL
    RETURNING record_number
)
SELECT (SELECT count(*) FROM inserted_rows), (SELECT count(*) FROM dup_rows);
```

**Interview talking point:** Why `row_number() OVER (PARTITION BY id ORDER BY record_number)`?
- PostgreSQL's `INSERT ... ON CONFLICT DO NOTHING` cannot tell you *which* input row conflicted if the *same* `id` appears twice inside the same batch, nor does it directly emit rejected duplicate rows.
- Partitioning by `id` assigns `rn = 1` to the first occurrence and `rn > 1` to intra-batch duplicates.
- The `LEFT JOIN inserted_rows ins ON ins.id = r.id AND r.rn = 1 WHERE ins.id IS NULL` anti-join captures **both** intra-batch duplicates (`rn > 1`) AND cross-batch duplicates (`rn = 1` that conflicted with an existing row in `events`).
- Result: **2.16x–2.21x measured speedup** on synthetic benchmarks and **~8.8k–24.2k events/sec** on real GH Archive data, with 100% mathematical equivalence to row-by-row insertion!

**Subtle PostgreSQL gotcha we caught and fixed (`clock_timestamp()` vs `now()`):**
- In PostgreSQL, `now()` returns the **start time of the current transaction** and stays frozen until `COMMIT`.
- Using `now()` for both `runs.started` and `runs.ended` inside one transaction yielded `duration_seconds = 0.000` and `NULL` throughput!
- Switching to `clock_timestamp()` records true wall-clock elapsed time inside the transaction.

---

## 3. Concurrency Control, Idempotency & Safe Batch Replay

**Preventing duplicate concurrent ingestion:**
- `SELECT pg_advisory_xact_lock(hashtext(source || ':' || batch))` serializes concurrent workers attempting to load the same `(source, batch)` without locking the entire `runs` table.
- A partial unique index `CREATE UNIQUE INDEX runs_batch_success ON runs(source, batch) WHERE status='success'` enforces at-most-one active successful run per batch at the database constraint level (defense in depth).
- `events` has `PRIMARY KEY (source, id)` with `ON CONFLICT DO NOTHING`, making event writes idempotent even across overlapping batches.

**Controlled Failure Recovery & Replay (`recovery.py`):**
- **Mid-stream failure:** All writes inside `with c.transaction():` roll back atomically (zero partial `events`, `rejected_records`, `duplicate_records`, or `quarantine_records`). The outer transaction marks `runs.status = 'failed'`, writes an `ingestion_manifests` row, and logs `ingest_failed` in `audit_log`.
- **Replaying a failed batch:** `replay_batch()` finds the prior failed `run_id`, re-ingests the batch with `replayed_from_run_id` set, and logs `batch_replayed`.
- **Superseding a successful batch (`supersede_existing=True`):** Under the advisory lock, transitions the prior `status='success'` run to `status='superseded'` (releasing the partial unique index without deleting history!), logs `batch_superseded`, and runs a fresh ingestion linked via `replayed_from_run_id`. Existing events remain deduplicated by `PRIMARY KEY (source, id)`.

---

## 4. Schema Contracts, Quarantine & Independent Reconciliation

- **Schema Contracts (`contracts.py`):** Explicitly define field types, lengths, `owner/name` repository format, int64 bounds (`type(actor) is int`, rejecting Python `bool` which is a subclass of `int`!), and timezone-aware timestamp bounds (`2008–2035`). Each contract version is hashed (`SHA-256`) and stored in `schema_contracts`.
- **Quarantine (`quarantine_records`):** Rejections are routed to quarantine with a `raw_hash` (SHA-256) and bounded `sanitized_payload` (JSONB truncated to 64 chars per field) so operators can debug malformed records without storing unbounded or sensitive raw payloads.
- **Independent Reconciliation (`batch_quality`):** Uses `CROSS JOIN LATERAL` counts against `events`, `rejected_records`, and `duplicate_records` to verify `received == inserted + rejected + duplicate_count` and `actual_* == recorded`. If anyone tampers with run counters or partial writes ever leaked, `quality_status` immediately flips to `FAIL`.

---

## 5. End-to-End Batch Lineage & Auditability

- `events.run_id` traces every row back to its originating ingestion run.
- `ingestion_manifests` records immutable provenance per run: `pipeline_version`, `contract_name`, `contract_version`, `contract_hash`, `source_uri`, `input_sha256`, `ingestion_mode`, `replayed_from_run_id`, and `parameters`.
- `ingestion_checkpoints` tracks high-water marks `(source, stream_key)` for incremental UTC hour discovery (`next_incremental_hours`, lagging 2 hours behind `now()` so GH Archive hourly files have closed).
- `audit_log` provides an append-only ledger of lifecycle actions (`ingest_started`, `ingest_succeeded`, `ingest_failed`, `batch_superseded`, `batch_replayed`, `quarantine_resolved`, `prefect_flow_completed`).

---

## 6. Rate-Limit Handling & HTTP Reliability (`reliability.py`)

- `retry_get` retries only transient transport failures (`ConnectionError`, `Timeout`) and transient HTTP statuses (`429`, `500`, `502`, `503`, `504`). Non-retryable `4xx` errors (e.g., `404`) fail fast.
- Parses both RFC 7231 `Retry-After` (seconds or HTTP-date) and GitHub-style `X-RateLimit-Remaining: 0` + `X-RateLimit-Reset` Unix timestamps, capped by `max_backoff=60s` to avoid unbounded stalls.
- Supports optional randomized jitter to prevent thundering herds, plus a thread-safe `TokenBucketRateLimiter` for steady request pacing.

---

## 7. Prefect 3 Orchestration & Operational Monitoring

- **Prefect (`orchestration.py`):** Four production flows (`talentgraph-demo-pipeline`, `talentgraph-incremental-github`, `talentgraph-replay-batch`, `talentgraph-health-audit`) with task-level retries, per-batch fault isolation in incremental loops, optional strict DQ gates, and PostgreSQL telemetry persisted in `orchestration_runs`.
- **Observability (`app.py` + `dashboard.html`):**
  - Multi-tab web UI covering Intelligence Overview, Data Quality & Quarantine, Lineage & Recovery, and Pipeline Health & Prefect.
  - Native Prometheus `/metrics` endpoint exposing event counts, run status counts, `batch_quality` verdicts, pending quarantine counts, and freshness lag in seconds.

---

## 8. Scaling Path & Trade-Offs (Common Interview Follow-Up)

| Dimension | TalentGraph 2.2 (Single-Node PostgreSQL) | Next-Stage Scale (100M+ events/day) |
|---|---|---|
| Storage | PostgreSQL 16 with B-tree indexes | Time-partitioned Postgres (`pg_partman`) or Iceberg/Parquet lakehouse + ClickHouse/DuckDB OLAP |
| Ingestion | Streaming Python + `COPY` into temp staging | Distributed workers (Kafka + Flink/Spark Structured Streaming) or parallel Prefect task runners |
| Deduplication | Composite PK `(source, id)` | Bloom filters + Iceberg `MERGE INTO` partitioned by event day |
| Technology Signals | Deterministic repo-name regex heuristics | GitHub REST/GraphQL language metadata enrichment (rate-limited with cached repo dimension table) |
| Security | Local Docker demo credentials | TLS, OIDC/OAuth2 dashboard auth, secrets manager (Vault/AWS SM), read-only DB role for API |

---

## 9. Practical Interview Questions & Reference Answers

### PostgreSQL & SQL

**Q1. Why does `batch_quality` use `CROSS JOIN LATERAL` instead of joining `events`, `rejected_records`, and `duplicate_records` directly to `runs`?**
> Direct multi-table joins across three 1-to-N child tables cause a Cartesian fan-out (`|events| × |rejected| × |duplicates|`), inflating `count(*)` and exploding memory. `LATERAL` subqueries aggregate each child table independently per `runs.id` using their `run_id` indexes.

**Q2. Write the SQL pattern used in TalentGraph 2.2 to atomically insert unique rows AND record both intra-batch and cross-batch duplicates from a staging table.**
> Assign `row_number() OVER (PARTITION BY id ORDER BY record_number) AS rn` in a `ranked` CTE, insert `WHERE rn = 1` with `ON CONFLICT (source, id) DO NOTHING RETURNING id` in `inserted_rows`, then anti-join `ranked r LEFT JOIN inserted_rows ins ON ins.id = r.id AND r.rn = 1 WHERE ins.id IS NULL` to insert every duplicate into `duplicate_records`.

**Q3. Why did `runs.ended - runs.started` evaluate to `0.000` seconds before our fix, and how did `clock_timestamp()` solve it?**
> PostgreSQL's `now()` (and `CURRENT_TIMESTAMP`) returns the timestamp at the start of the current transaction and stays constant until `COMMIT`. Because `ingest()` wraps the run inside a single transaction, `started` and `ended` were identical. `clock_timestamp()` returns the live OS wall clock inside the transaction.

**Q4. How do `pg_advisory_xact_lock` and the partial unique index `runs_batch_success` complement each other?**
> `pg_advisory_xact_lock(hashtext(source || ':' || batch))` serializes concurrent workers for the same batch without locking unrelated batches and auto-releases on commit/rollback. The partial unique index `WHERE status='success'` acts as a database-enforced invariant even if a caller bypasses the application lock — while allowing historical `'failed'` and `'superseded'` runs for the same batch to coexist.

### Python & Pipeline Engineering

**Q5. Why does `contracts.py` check `type(actor) is int` instead of `isinstance(actor, int)`?**
> In Python, `bool` is a subclass of `int` (`isinstance(True, int) == True`). Checking `type(actor) is int` ensures malformed JSON booleans (`actor.id: true`) are rejected and quarantined instead of silently coerced to `actor_id = 1`.

**Q6. What is the difference between `tracemalloc` peak memory and OS Process RSS (`VmRSS`), and why did we report both?**
> `tracemalloc` measures only Python heap allocations during the traced block (~3.7–5.4 MB here, proving streaming chunk sizes stay flat). `VmRSS` / `ru_maxrss` (~57–66 MB) measures total resident physical memory of the Python worker process including the interpreter, `psycopg`/`libpq` C extensions, and `zlib` buffers — and excludes the separate PostgreSQL server container.

**Q7. How does `retry_get` avoid thundering herds and respect API rate limits?**
> It retries only transient transport errors and HTTP `429`/`5xx` (failing fast on `404`/`400`), parses both RFC 7231 `Retry-After` (seconds or HTTP-date) and GitHub `X-RateLimit-Reset` headers, caps waits at `max_backoff=60s`, adds optional randomized jitter, and integrates a thread-safe `TokenBucketRateLimiter`.

### System Design

**Q8. How would you scale TalentGraph from 137k events/hour to 100M events/day without breaking lineage or idempotency?**
> Partition `events` by day (`PARTITION BY RANGE (occurred)`) or land bronze/silver Parquet in Iceberg on object storage; replace single-process ingestion with distributed Prefect workers partitioned by UTC hour; keep the exact same `(source, id)` idempotency key and `ingestion_manifests` contract ledger; and serve analytical aggregations from materialized views or a columnar OLAP engine (ClickHouse/DuckDB).

**Q9. Why do we avoid storing raw rejected JSON payloads in `quarantine_records`?**
> Raw payloads can be arbitrarily large (risking storage bloat/DoS) or contain unexpected sensitive fields. Storing `raw_hash` (SHA-256) plus bounded, type-annotated `sanitized_payload` (truncated to 64 chars per field) gives operators enough diagnostic context to fix upstream issues safely.

