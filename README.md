# TalentGraph 2.2

Industrial-grade developer activity intelligence and data engineering platform | **Python 3.12 · PostgreSQL 16 · FastAPI · Prefect 3 · Docker**

Designed to explore public software development activity and demonstrate production data engineering practices — **not** to score hiring suitability.

![Architecture](docs/architecture.svg)

---

## Technical Case Study

### Business Problem
Public software activity feeds (such as GH Archive hourly `.json.gz` dumps containing 130,000+ events/hour) are noisy, schema-drifting, and prone to duplicates and transient network failures. Naive row-by-row ingestion pipelines suffer from slow write throughput, silent counter drift, partial writes on mid-stream crashes, and no safe mechanism to audit or replay batches.

### Architecture & Key Engineering Decisions
- **PostgreSQL 16 as ACID Warehouse & Concurrency Coordinator:** Enforces idempotency via composite primary keys `(source, id)`, transaction-scoped advisory locks (`pg_advisory_xact_lock(hashtext(source || ':' || batch))`), and a partial unique index (`runs_batch_success`).
- **Chunked `COPY` + Staging CTE Anti-Join (`pipeline.py`):** Streams records in 10,000-row chunks into `ON COMMIT DROP` staging tables (`_stg_events`, `_stg_rejected`), then executes a single set-based `row_number() OVER (PARTITION BY id)` + `INSERT ... ON CONFLICT DO NOTHING` + `LEFT JOIN` anti-join to capture both intra-batch and cross-batch duplicates atomically.
- **Versioned Schema Contracts & Sanitized Quarantine (`contracts.py`):** Every record is validated against a SHA-256-fingerprinted contract (`talentgraph.activity_event@2.2`). Rejected records are quarantined with a SHA-256 raw digest and bounded sanitized JSONB metadata (no unbounded raw payloads stored).
- **Independent Reconciliation & End-to-End Lineage (`schema.sql`, `recovery.py`):** `batch_quality` reconciles recorded run counters against physical table rows (`events`, `rejected_records`, `duplicate_records`), while `ingestion_manifests`, `ingestion_checkpoints`, and `audit_log` provide immutable provenance and controlled replay/supersede recovery.
- **True Wall-Clock Telemetry & Observability (`orchestration.py`, `app.py`):** Uses PostgreSQL `clock_timestamp()` (avoiding transaction-frozen `now()`), Prefect 3 flows persisted to `orchestration_runs`, Prometheus `/metrics`, and a 4-tab responsive dashboard.

### Measurable Results (Single Docker Host — 8 vCPU Intel Xeon, 31.3 GB RAM, PG 16.16)
- **2.17x–2.18x ingestion speedup** over TalentGraph 2.1 row-by-row inserts (50,000 clean events: `9.996s → 4.608s`, `10,851 ev/s`) with 100% identical `batch_quality` reconciliation.
- **Real public GH Archive (`2026-01-01-0.json.gz`):** 137,019 events streamed, validated, deduplicated, and committed in **16.664s** (`8,222.6 ev/s`), automatically quarantining 2 malformed records and accounting for 1 duplicate (`WARN`).
- **Bounded memory profile:** Peak Python heap (`tracemalloc`) stays at **3.72–5.37 MB**; total Python worker process RSS (`VmRSS`) stays at **57.0–65.8 MB** (PostgreSQL runs in a separate container).
- **Zero-downtime 2.1 → 2.2 migration:** Verified additive migration against an existing 2.1 database preserving all legacy rows and views.

### Limitations
- Single-node PostgreSQL storage (not horizontally partitioned for multi-terabyte scale).
- Technology ecosystem groupings use deterministic repo-name regex heuristics, not GitHub REST language metadata.
- HTTP retries cover request establishment and `429`/`5xx`, not mid-stream gzip drops (which roll back atomically and recover via `replay_batch`).
- Local development credentials (`talent` / `localdemo`) and unauthenticated dashboard bound to `127.0.0.1:8000` (not hardened for public internet deployment).

---

## Batch Lineage & Failure Recovery Flow

![Batch Lineage and Recovery Flow](docs/lineage_recovery_flow.svg)

---

## Dashboard Screenshots (Live Backend Data)

### 1. Intelligence Overview & Technology Trends (`demo` namespace — `PASS` / `SYNTHETIC_FIXED`)
![Overview Dashboard](docs/screenshots/01_overview_demo.png)

### 2. Data Quality, Freshness SLA & Quarantine Triage (`github` GH Archive — `WARN` / `STALE`)
![Data Quality & Quarantine](docs/screenshots/02_quality_quarantine_github.png)

### 3. Batch Lineage, Manifests, Checkpoints & Audit Log (`github` namespace)
![Lineage & Recovery](docs/screenshots/03_lineage_github.png)

### 4. Pipeline Health, Throughput Telemetry & Prefect Orchestration (`github` namespace)
![Pipeline Health & Prefect](docs/screenshots/04_health_prefect_github.png)

### 5. Responsive Mobile Viewport (`390×844`)
<img src="docs/screenshots/05_mobile_overview.png" alt="Mobile Dashboard" width="320"/>

---

## Reproducible Benchmarks

![Measured Benchmark Chart](docs/benchmarks_chart.svg)

Full hardware details, methodology, Python heap (`tracemalloc`) vs total process RSS (`VmRSS`) definitions, and limitations are documented in [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md).

| Benchmark | Workload | Duration (s) | Throughput | Python Heap | Process RSS | DQ Verdict |
|---|---|---:|---:|---:|---:|---|
| Synthetic 10k (2.1 row-by-row) | 10,000 clean events | 1.883 | 5,309.7 ev/s | — | — | `PASS` |
| Synthetic 10k (2.2 bulk COPY) | 10,000 clean events | 0.865 | 11,567.9 ev/s (**2.18x**) | 3.72 MB | 57.04 MB | `PASS` |
| Synthetic 50k (2.1 row-by-row) | 50,000 clean events | 9.996 | 5,002.0 ev/s | — | — | `PASS` |
| Synthetic 50k (2.2 bulk COPY) | 50,000 clean events | 4.608 | 10,851.2 ev/s (**2.17x**) | 3.88 MB | 62.98 MB | `PASS` |
| Synthetic 100k (2.2 bulk COPY) | 100,000 clean events | 9.082 | 11,010.4 ev/s | 3.87 MB | 63.05 MB | `PASS` |
| Synthetic 50k dirty (15% dup, 5% bad) | 50,000 mixed events | 4.803 | 10,409.0 ev/s | 3.88 MB | 63.35 MB | `WARN` |
| Public GH Archive (`2026-01-01-0`) | 137,019 real events | 16.664 | 8,222.6 ev/s | 5.37 MB | 65.78 MB | `WARN` |

---

## Quick Start

```sh
docker compose up -d --build
```

- **Dashboard:** http://127.0.0.1:8000
- **OpenAPI Docs:** http://127.0.0.1:8000/docs
- **Prometheus Metrics:** http://127.0.0.1:8000/metrics

### Ingestion, Orchestration & Verification Commands

```sh
# Load a single public GH Archive UTC hour (requires internet access)
docker compose exec -T app python pipeline.py --hour 2026-01-01-0

# Checkpoint-driven incremental ingestion
docker compose exec -T app python pipeline.py --incremental --max-hours 4

# Generate Markdown Data Quality report
docker compose exec -T app python pipeline.py --dq-report github

# Run Prefect 3 orchestration flows
docker compose exec -T app python orchestration.py --flow demo
docker compose exec -T app python orchestration.py --flow health
docker compose --profile orchestration run --rm orchestrator

# Run full test suite
docker compose exec -T app python -m unittest discover -s tests -p test_reliability.py
docker compose exec -T app python -m tests.integration
docker compose exec -T app pytest -v tests/

# Reproduce benchmarks
docker compose exec -T app python benchmarks/run_benchmarks.py --fresh-public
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

## Documentation

- [Data Quality, Schema Contracts & Quarantine](docs/data_quality.md)
- [Reproducible Performance Benchmarks](benchmarks/RESULTS.md)
- [Technical Interview Study Guide (with Practical Q&A)](docs/INTERVIEW_STUDY_GUIDE.md)
- [Proposed Release Plan](docs/RELEASE_PLAN.md)

Data source: [GH Archive](https://www.gharchive.org/). Synthetic records are explicitly isolated and labelled. Public activity volume is never a proxy for engineering skill.
