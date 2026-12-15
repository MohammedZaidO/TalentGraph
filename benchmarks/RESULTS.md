# TalentGraph 2.2 Reproducible Performance Benchmarks

All measurements below were collected directly against PostgreSQL inside the Docker Compose environment using `benchmarks/run_benchmarks.py`. Synthetic datasets and public GH Archive datasets are explicitly separated and labelled.

## Runtime Environment
- Timestamp (UTC): `2026-12-15T20:08:56.224499+00:00`
- Python: `3.12.16`
- PostgreSQL: `16.16 (Debian 16.16-1.pgdg13+1)`
- CPU cores visible: `8`
- Platform: `Linux-6.8.0-1060-aws-x86_64-with-glibc2.41`

## 1. Synthetic Ingestion: 2.1 Row-by-Row INSERT vs 2.2 Bulk COPY + Staging CTE

| Dataset | 2.1 Row-by-Row (s) | 2.1 Events/s | 2.2 Bulk COPY (s) | 2.2 Events/s | Speedup | DQ Status |
|---|---:|---:|---:|---:|---:|---|
| Synthetic (10,000 clean events) | 1.851 | 5,403.5 | 0.838 | 11,931.8 | **2.21x** | `PASS` |
| Synthetic (50,000 clean events) | 9.211 | 5,428.4 | 4.265 | 11,724.4 | **2.16x** | `PASS` |
| Synthetic (100,000 clean events) | — | — | 8.911 | 11,222.0 | — | `PASS` |

## 2. Synthetic Data Quality & Deduplication Overhead (Bulk COPY, 50,000 events)

| Scenario | Received | Inserted | Duplicates | Quarantined | Duration (s) | Events/s | Peak Python (MB) | DQ Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Synthetic 50k (0% dup, 0% malformed) | 50,000 | 50,000 | 0 | 0 | 5.119 | 9,767.8 | 3.86 | `PASS` |
| Synthetic 50k (15% dup, 5% malformed) | 50,000 | 40,124 | 7,444 | 2,432 | 4.263 | 11,728.7 | 3.88 | `WARN` |

## 3. Permitted Public Data Benchmark (GH Archive)

- Source URI: `https://data.gharchive.org/2026-01-01-0.json.gz`
- Received: `137,019` events | Inserted: `137,016` | Duplicates: `1` | Quarantined: `2`
- End-to-end wall time (HTTP download + gunzip + schema contract validation + PostgreSQL COPY + reconciliation): **15.533s** (**8,821.4 events/s**)
- Peak Python heap (`tracemalloc`): `5.37 MB`
- Reconciliation (`batch_quality`): `WARN`

## How to Reproduce

```sh
docker compose up -d --build
docker compose exec -T app python benchmarks/run_benchmarks.py
```
