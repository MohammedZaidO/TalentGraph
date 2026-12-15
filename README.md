# TalentGraph 2.2

Industrial-grade developer activity intelligence and data engineering platform | **Python 3.12 · PostgreSQL 16 · FastAPI · Prefect 3 · Docker**

Designed to explore public software development activity and demonstrate production data engineering practices — **not** to score hiring suitability.

![Architecture](docs/architecture.svg)

---

## What's New in TalentGraph 2.2

1. **Schema Contracts & Quarantine (`contracts.py`, `schema_contracts`, `quarantine_records`)**
   - Versioned, SHA-256-fingerprinted event contract (`talentgraph.activity_event@2.2`) enforcing field types, lengths, `owner/repo` format, int64 actor bounds, and timezone-aware timestamp bounds.
   - Rejected records are routed to `quarantine_records` with SHA-256 raw digest and bounded sanitized metadata (no unbounded raw payloads stored) plus triage/resolution APIs.
2. **End-to-End Batch Lineage & Auditability (`ingestion_manifests`, `audit_log`, `batch_lineage`)**
   - Immutable per-run manifests capturing pipeline version, contract hash, source URI, streaming `input_sha256`, ingestion mode, and `replayed_from_run_id`.
   - Append-only `audit_log` tracking ingestion lifecycle, replay/supersede actions, checkpoint resets, quarantine resolutions, and Prefect flow completions.
3. **Controlled Failure Recovery, Checkpointing & Safe Replay (`recovery.py`, `ingestion_checkpoints`)**
   - Transaction-scoped advisory locks (`pg_advisory_xact_lock`) and partial unique index (`runs_batch_success`).
   - Atomic rollback on mid-stream failures (zero partial writes).
   - Controlled `replay_batch()` to recover failed runs or supersede successful runs cleanly while preserving full lineage and idempotency.
4. **High-Throughput PostgreSQL `COPY` + Incremental Ingestion (`pipeline.py`, `reliability.py`)**
   - Chunked `COPY ... FROM STDIN` into `ON COMMIT DROP` staging tables followed by set-based CTE deduplication and anti-join duplicate accounting (**2.16x–2.21x faster** than 2.1 row-by-row inserts with 100% identical `batch_quality` reconciliation).
   - Checkpoint-driven incremental UTC hour discovery (`--incremental`, `--since`/`--until`).
   - Rate-limit-aware HTTP client honoring `Retry-After` and `X-RateLimit-Reset` headers, optional jitter, and a thread-safe `TokenBucketRateLimiter`.
   - True wall-clock run duration tracking using PostgreSQL `clock_timestamp()` instead of transaction-frozen `now()`.
5. **Prefect 3 Orchestration & Observability (`orchestration.py`, `/metrics`, `dashboard.html`)**
   - Prefect flows for demo ingestion, incremental GH Archive ingestion, controlled batch replay, and freshness/DQ health audits, persisted to `orchestration_runs`.
   - Multi-tab analytics & operational dashboard (Overview & Trends, Data Quality & Quarantine, Lineage & Recovery, Pipeline Health & Prefect) and Prometheus `/metrics` endpoint.

![Batch Lineage and Recovery Flow](docs/lineage_recovery_flow.svg)

---

## Quick Start

```sh
docker compose up -d --build
```

- **Dashboard:** http://127.0.0.1:8000
- **OpenAPI Docs:** http://127.0.0.1:8000/docs
- **Prometheus Metrics:** http://127.0.0.1:8000/metrics

### Ingestion & Orchestration CLI

```sh
# Load a single public GH Archive UTC hour (requires internet access)
docker compose exec -T app python pipeline.py --hour 2026-01-01-0

# Load a range of UTC hours
docker compose exec -T app python pipeline.py --since 2026-01-01-0 --until 2026-01-01-2

# Checkpoint-driven incremental ingestion
docker compose exec -T app python pipeline.py --incremental --max-hours 4

# Generate Markdown Data Quality report
docker compose exec -T app python pipeline.py --dq-report github

# Run Prefect 3 orchestration flows
docker compose exec -T app python orchestration.py --flow demo
docker compose exec -T app python orchestration.py --flow health
docker compose --profile orchestration run --rm orchestrator
```

---

## API Reference

| Endpoint | Method | Purpose |
|---|---|---|
| `/` | `GET` | Multi-tab analytics & pipeline observability dashboard (`?source=demo\|github&tab=overview\|quality\|lineage\|health`) |
| `/api/overview` | `GET` | KPIs, daily activity trend, event types, top repos, run history |
| `/api/trends` | `GET` | Repository ecosystem heuristics, daily event breakdown, top contributors |
| `/api/developers` | `GET` | Paginated, searchable developer directory (`q`, `limit`, `offset`) |
| `/api/quality` | `GET` | Active schema contract, freshness SLA, `batch_quality` reconciliation, quarantine summary |
| `/api/quarantine` | `GET` | Inspect quarantined records with resolution filter (`all`, `pending`, `ignored`, `fixed`, `replayed`) |
| `/api/quarantine/{id}/resolve` | `POST` | Resolve a quarantined record with audit trail |
| `/api/lineage` & `/api/lineage/{run_id}` | `GET` | Ingestion manifests, checkpoints, replay ancestry, and audit log |
| `/api/replay` | `POST` | Controlled batch replay with explicit `supersede_existing` guard |
| `/api/health` | `GET` | Run performance telemetry, rejection breakdown, freshness SLA, checkpoints, Prefect runs |
| `/metrics` | `GET` | Prometheus text exposition format metrics |

---

## Verification & Test Results (Local Docker Stack)

Executed inside `docker compose` against PostgreSQL 16.16 and Python 3.12.16:

```sh
docker compose exec -T app python -m unittest discover -s tests -p test_reliability.py  # 3/3 passed
docker compose exec -T app python -m tests.integration                                  # reliability + lineage passed
docker compose exec -T app pytest -v tests/                                             # 22/22 passed
```

### Benchmark Summary (Measured — see `benchmarks/RESULTS.md`)

| Benchmark | Workload | Duration (s) | Throughput | Peak Python Heap | DQ Verdict |
|---|---|---:|---:|---:|---|
| Synthetic 10k (2.1 row-by-row) | 10,000 clean events | 1.851 | 5,403.5 ev/s | — | `PASS` |
| Synthetic 10k (2.2 bulk COPY) | 10,000 clean events | 0.838 | 11,931.8 ev/s (**2.21x**) | — | `PASS` |
| Synthetic 50k (2.1 row-by-row) | 50,000 clean events | 9.211 | 5,428.4 ev/s | — | `PASS` |
| Synthetic 50k (2.2 bulk COPY) | 50,000 clean events | 4.265 | 11,724.4 ev/s (**2.16x**) | 3.86 MB | `PASS` |
| Synthetic 100k (2.2 bulk COPY) | 100,000 clean events | 8.911 | 11,222.0 ev/s | — | `PASS` |
| Synthetic 50k dirty (15% dup, 5% malformed) | 50,000 mixed events | 4.263 | 11,728.7 ev/s | 3.88 MB | `WARN` |
| Public GH Archive (`2026-01-01-0.json.gz`) | 137,019 real events (HTTP + gunzip + COPY) | 15.533 | 8,821.4 ev/s | 5.37 MB | `WARN` (2 quarantined, 1 dup) |

---

## Documentation

- [Data Quality, Schema Contracts & Quarantine](docs/data_quality.md)
- [Reproducible Performance Benchmarks](benchmarks/RESULTS.md)
- [Technical Interview Study Guide](docs/INTERVIEW_STUDY_GUIDE.md)
- [Proposed Release Plan](docs/RELEASE_PLAN.md)

---

## Limitations & Ethical Boundaries

- **Single-node PostgreSQL architecture:** Optimized for local/medium-scale workloads (tens of millions of events); very large multi-terabyte workloads would require partitioned storage or a columnar OLAP engine (see `docs/INTERVIEW_STUDY_GUIDE.md` §8).
- **Heuristic ecosystem trends:** Technology/ecosystem groupings in `technology_trends` are derived from deterministic repository-name regex rules rather than GitHub REST language API metadata; synthetic demo repositories are explicitly labelled `Synthetic Repo Pool`.
- **Mid-stream HTTP interruption:** Retries cover HTTP request establishment and transient status codes (`429`, `5xx`), not mid-stream gzip drops; a mid-stream failure rolls back atomically and is recovered via `replay_batch` or re-running the hour.
- **No production auth / demo credentials:** `compose.yaml` uses local development credentials (`talent` / `localdemo`) bound to `127.0.0.1:8000`. Do not expose publicly without TLS, authentication, and secrets management.
- **Not a hiring score:** Public GitHub activity is incomplete and volume is never a proxy for engineering skill.

Data source: [GH Archive](https://www.gharchive.org/). Synthetic records are explicitly isolated and labelled.
