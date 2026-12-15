# TalentGraph 2.2 Reproducible Performance Benchmarks

All measurements below were collected directly against PostgreSQL inside the Docker Compose environment using `benchmarks/run_benchmarks.py`. Synthetic datasets and public GH Archive datasets are explicitly separated and labelled.

![Measured Benchmark Chart](../docs/benchmarks_chart.svg)

## Hardware & Runtime Environment
- Timestamp (UTC): `2026-12-15T21:28:55.981042+00:00`
- CPU Model: `Intel(R) Xeon(R) Processor`
- CPU Cores Visible: `8`
- Host RAM: `31.34 GB`
- OS / Platform: `Linux-6.8.0-1060-aws-x86_64-with-glibc2.41` (Docker container: `True`)
- Python: `3.12.16`
- PostgreSQL: `16.16 (Debian 16.16-1.pgdg13+1)`

## Methodology & Memory Definitions
- **Workload isolation:** Every synthetic benchmark runs in its own unique source namespace (`bench_*`), executes full schema-contract validation, staging, deduplication, lineage manifest creation, and `batch_quality` reconciliation, and cleans up its namespace afterward.
- **Public workload:** Streams `https://data.gharchive.org/2026-01-01-0.json.gz` over HTTPS with on-the-fly `gzip` decompression, SHA-256 input hashing, contract validation, chunked `COPY` (`chunk_size=10,000`), and atomic merge.
- **Python Heap (`tracemalloc`):** Peak Python-allocated object memory during the ingestion call only. Excludes the Python interpreter baseline, C extensions (`psycopg`/`libpq`, `zlib`), and OS page cache.
- **Total Process RSS (`VmRSS` / `ru_maxrss`):** Resident physical memory of the entire Python worker process (interpreter + C extensions + stream buffers). PostgreSQL server memory runs in the separate `db` container and is not included in worker RSS.

## 1. Synthetic Ingestion: 2.1 Row-by-Row INSERT vs 2.2 Bulk COPY + Staging CTE

| Dataset | 2.1 Row-by-Row (s) | 2.1 Events/s | 2.2 Bulk COPY (s) | 2.2 Events/s | Speedup | COPY Python Heap (MB) | COPY Process RSS (MB) | DQ Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Synthetic (10,000 clean events) | 1.883 | 5,309.7 | 0.865 | 11,567.9 | **2.18x** | 3.72 | 57.04 | `PASS` |
| Synthetic (50,000 clean events) | 9.996 | 5,002.0 | 4.608 | 10,851.2 | **2.17x** | 3.88 | 62.98 | `PASS` |
| Synthetic (100,000 clean events) | — | — | 9.082 | 11,010.4 | — | 3.87 | 63.05 | `PASS` |

## 2. Synthetic Data Quality & Deduplication Overhead (Bulk COPY, 50,000 events)

| Scenario | Received | Inserted | Duplicates | Quarantined | Duration (s) | Events/s | Python Heap (MB) | Process RSS (MB) | DQ Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Synthetic 50k (0% dup, 0% malformed) | 50,000 | 50,000 | 0 | 0 | 4.362 | 11,461.5 | 3.86 | 63.08 | `PASS` |
| Synthetic 50k (15% dup, 5% malformed) | 50,000 | 40,124 | 7,444 | 2,432 | 4.803 | 10,409.0 | 3.88 | 63.35 | `WARN` |

## 3. Permitted Public Data Benchmark (GH Archive)

- Source URI: `https://data.gharchive.org/2026-01-01-0.json.gz`
- Received: `137,019` events | Inserted: `137,016` | Duplicates: `1` | Quarantined: `2`
- End-to-end wall time (HTTPS download + gunzip + schema contract validation + PostgreSQL COPY + reconciliation): **16.664s** (**8,222.6 events/s**)
- Peak Python heap (`tracemalloc`): `5.37 MB`
- Total Python worker RSS (`VmRSS` after ingest / `ru_maxrss` high-water): `65.78 MB` / `65.16 MB`
- Reconciliation (`batch_quality`): `WARN`

## Benchmark Limitations
- Single-run measurements on a single Docker host (shared local disk/loopback network); production throughput depends on disk IOPS, WAL settings, network latency to `data.gharchive.org`, and concurrent analytical query load.
- Public GH Archive wall time includes external HTTPS download latency, which varies with network conditions.
- Worker RSS (`VmRSS`) reflects only the Python ingestion container; PostgreSQL shared buffers and WAL I/O reside in the `db` container.

## How to Reproduce

```sh
docker compose up -d --build
docker compose exec -T app python benchmarks/run_benchmarks.py --fresh-public
```
