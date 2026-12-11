# TalentGraph 2.1

Developer activity intelligence and data engineering | Python · PostgreSQL · FastAPI · Docker

**Development preview — integration verification pending.** Designed to explore public software development activity, not to score hiring suitability.

![Architecture](docs/architecture.svg)

## Features

- Deterministic synthetic generator (10,000 events configured).
- Hourly GH Archive ingestion with transactional rollback, batch checkpoints and conflict-safe event IDs.
- Separate synthetic and public data namespaces.
- Developer aggregation by stable actor ID, indexed event storage and run history.
- Responsive dashboard with activity trends, event distribution, repository activity, quality metrics and username search.
- OpenAPI documentation and container-based integration checks.

## Quick start

```sh
git clone https://github.com/MohammedZaidO/TalentGraph.git
cd TalentGraph
docker compose up --build
```

Dashboard: http://localhost:8000  
API: http://localhost:8000/docs

Load an archived UTC hour (network access required):

```sh
docker compose exec app python pipeline.py --hour 2026-01-01-0
```

Select Public GitHub activity in the dashboard. Repeating a successful batch skips ingestion; the composite event key also prevents duplicate IDs across batches.

## Data model

| Object | Purpose |
|---|---|
| events | Source-separated activity records |
| developers | Aggregated actor activity view |
| runs | Batch status, counts and errors |

## Reliability and observability (2.1)

- Bounded HTTP retries for connection failures, timeouts and transient HTTP statuses (429, 500, 502, 503, 504), with 1/2/4-second backoff.
- Strict record validation and rejection diagnostics (record ordinal and reason; raw payloads are deliberately not retained).
- Transactional batch rollback and duplicate-safe event storage.
- Pipeline control centre and GET /api/health: batch outcomes, rejected records, duplicates, duration and throughput from PostgreSQL.
- Failed batches do not retain partial event or rejection writes. Stream interruptions roll back the batch; rerun the hour to recover. Retries cover request establishment, not mid-stream failures.
- Existing databases migrate additively on startup.

Run reliability tests inside the container:

```sh
docker compose exec app python -m unittest discover -s tests -p test_reliability.py
```

CI also exercises rollback and rejection logging on a fresh test database. Integration results for this release are pending verification.

## Verification

GitHub Actions checks startup, demo event count and repeated ingestion. Actual results should be recorded after the workflow completes. Dashboard screenshots will be added after a successful local run.

## Limitations and roadmap

The current implementation uses synchronous ingestion and PostgreSQL, not a distributed processing engine. GitHub REST enrichment, Prefect scheduling, fuzzy organization matching, Power BI and language analytics are future extensions. Public GitHub activity is incomplete, and activity volume is not a proxy for skill. No sensitive attributes or hiring scores are inferred. Local development credentials are not suitable for production. Do not expose the demo service publicly without authentication and appropriate security controls.

Data source: [GH Archive](https://www.gharchive.org/). Synthetic records are explicitly labeled in the interface.
