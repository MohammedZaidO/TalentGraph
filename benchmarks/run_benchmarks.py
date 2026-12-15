from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import sys
import time
import tracemalloc
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import archive, connect, init, ingest, synthetic_stream


def _cleanup_source(source: str) -> None:
    with connect() as c:
        c.execute("DELETE FROM audit_log WHERE source=%s", (source,))
        c.execute("DELETE FROM ingestion_checkpoints WHERE source=%s", (source,))
        c.execute("DELETE FROM ingestion_manifests WHERE source=%s", (source,))
        c.execute("DELETE FROM quarantine_records WHERE source=%s", (source,))
        c.execute("DELETE FROM duplicate_records WHERE run_id IN (SELECT id FROM runs WHERE source=%s)", (source,))
        c.execute("DELETE FROM rejected_records WHERE run_id IN (SELECT id FROM runs WHERE source=%s)", (source,))
        c.execute("DELETE FROM events WHERE source=%s", (source,))
        c.execute("DELETE FROM runs WHERE source=%s", (source,))


def _measure_ingest(source: str, batch: str, records, mode: str) -> dict:
    tracemalloc.start()
    t0 = time.perf_counter()
    res = ingest(source, batch, records, ingestion_mode=mode, detailed=True)
    elapsed = time.perf_counter() - t0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    with connect() as c:
        bq = c.execute(
            "SELECT quality_status FROM batch_quality WHERE id=%s",
            (res["run_id"],),
        ).fetchone()
    quality_status = bq[0] if bq else "UNKNOWN"
    return {
        "mode": mode,
        "received": res["received"],
        "inserted": res["inserted"],
        "rejected": res["rejected"],
        "duplicates": res["duplicates"],
        "duration_seconds": round(elapsed, 4),
        "events_per_second": round(res["received"] / max(elapsed, 1e-6), 1),
        "peak_python_mb": round(peak_bytes / (1024 * 1024), 2),
        "quality_status": quality_status,
    }


def run_all(include_public_hour: str | None = "2026-01-01-0") -> dict:
    init()
    with connect() as c:
        pg_version = c.execute("SHOW server_version").fetchone()[0]

    env_info = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python_version": platform.python_version(),
        "postgres_version": pg_version,
        "cpu_count": os.cpu_count(),
        "platform": platform.platform(),
    }

    synthetic_comparison = []
    for count in (10000, 50000):
        src_row = f"bench_row_{count}_{uuid.uuid4().hex[:6]}"
        src_copy = f"bench_copy_{count}_{uuid.uuid4().hex[:6]}"
        try:
            row_res = _measure_ingest(src_row, f"synth-{count}", synthetic_stream(count=count, seed=100 + count), "row_insert")
            copy_res = _measure_ingest(src_copy, f"synth-{count}", synthetic_stream(count=count, seed=100 + count), "bulk_copy")
            speedup = round(row_res["duration_seconds"] / max(copy_res["duration_seconds"], 1e-6), 2)
            synthetic_comparison.append({
                "dataset": f"Synthetic ({count:,} clean events)",
                "count": count,
                "row_insert": row_res,
                "bulk_copy": copy_res,
                "speedup_x": speedup,
            })
        finally:
            _cleanup_source(src_row)
            _cleanup_source(src_copy)

    # 100k bulk_copy scalability benchmark
    src_100k = f"bench_copy_100k_{uuid.uuid4().hex[:6]}"
    try:
        bulk_100k = _measure_ingest(src_100k, "synth-100000", synthetic_stream(count=100000, seed=999), "bulk_copy")
    finally:
        _cleanup_source(src_100k)

    # Dirty data (duplicates + malformed quarantine) overhead benchmark
    dq_overhead = []
    for label, dup_ratio, mal_ratio in [
        ("Synthetic 50k (0% dup, 0% malformed)", 0.0, 0.0),
        ("Synthetic 50k (15% dup, 5% malformed)", 0.15, 0.05),
    ]:
        src_dq = f"bench_dq_{uuid.uuid4().hex[:6]}"
        try:
            res = _measure_ingest(
                src_dq,
                "dq-bench",
                synthetic_stream(count=50000, seed=777, duplicate_ratio=dup_ratio, malformed_ratio=mal_ratio),
                "bulk_copy",
            )
            dq_overhead.append({"scenario": label, **res})
        finally:
            _cleanup_source(src_dq)

    # Permitted public GH Archive single-hour benchmark (kept in github namespace if successful)
    public_result = {"hour": include_public_hour, "status": "skipped"}
    if include_public_hour:
        try:
            t0 = time.perf_counter()
            tracemalloc.start()
            res = ingest(
                "github",
                include_public_hour,
                archive(include_public_hour),
                ingestion_mode="bulk_copy",
                source_uri=f"https://data.gharchive.org/{include_public_hour}.json.gz",
                actor="benchmark_runner",
                detailed=True,
            )
            elapsed = time.perf_counter() - t0
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            if res.get("status") == "already_loaded":
                with connect() as c:
                    row = c.execute(
                        "SELECT id, received, inserted, rejected, duplicate_count, quality_status FROM batch_quality WHERE source='github' AND batch=%s ORDER BY id DESC LIMIT 1",
                        (include_public_hour,),
                    ).fetchone()
                public_result = {
                    "hour": include_public_hour,
                    "status": "already_loaded",
                    "received": row[1],
                    "inserted": row[2],
                    "rejected": row[3],
                    "duplicates": row[4],
                    "quality_status": row[5],
                }
            else:
                with connect() as c:
                    bq = c.execute("SELECT quality_status FROM batch_quality WHERE id=%s", (res["run_id"],)).fetchone()
                public_result = {
                    "hour": include_public_hour,
                    "status": "success",
                    "source_uri": f"https://data.gharchive.org/{include_public_hour}.json.gz",
                    "received": res["received"],
                    "inserted": res["inserted"],
                    "rejected": res["rejected"],
                    "duplicates": res["duplicates"],
                    "duration_seconds": round(elapsed, 4),
                    "events_per_second": round(res["received"] / max(elapsed, 1e-6), 1),
                    "peak_python_mb": round(peak_bytes / (1024 * 1024), 2),
                    "quality_status": bq[0] if bq else "UNKNOWN",
                }
        except Exception as exc:
            tracemalloc.stop()
            public_result = {
                "hour": include_public_hour,
                "status": "unavailable",
                "error": f"{type(exc).__name__}: {str(exc)[:180]}",
            }

    return {
        "environment": env_info,
        "synthetic_row_vs_copy": synthetic_comparison,
        "synthetic_100k_bulk_copy": bulk_100k,
        "synthetic_dq_overhead": dq_overhead,
        "public_gharchive_hour": public_result,
    }


def render_markdown(results: dict) -> str:
    env = results["environment"]
    lines = [
        "# TalentGraph 2.2 Reproducible Performance Benchmarks",
        "",
        "All measurements below were collected directly against PostgreSQL inside the Docker Compose environment using `benchmarks/run_benchmarks.py`. Synthetic datasets and public GH Archive datasets are explicitly separated and labelled.",
        "",
        "## Runtime Environment",
        f"- Timestamp (UTC): `{env['timestamp_utc']}`",
        f"- Python: `{env['python_version']}`",
        f"- PostgreSQL: `{env['postgres_version']}`",
        f"- CPU cores visible: `{env['cpu_count']}`",
        f"- Platform: `{env['platform']}`",
        "",
        "## 1. Synthetic Ingestion: 2.1 Row-by-Row INSERT vs 2.2 Bulk COPY + Staging CTE",
        "",
        "| Dataset | 2.1 Row-by-Row (s) | 2.1 Events/s | 2.2 Bulk COPY (s) | 2.2 Events/s | Speedup | DQ Status |",
        "|---|---:|---:|---:|---:|---:|---|",
    ]
    for item in results["synthetic_row_vs_copy"]:
        r = item["row_insert"]
        b = item["bulk_copy"]
        lines.append(
            f"| {item['dataset']} | {r['duration_seconds']:.3f} | {r['events_per_second']:,.1f} | "
            f"{b['duration_seconds']:.3f} | {b['events_per_second']:,.1f} | **{item['speedup_x']}x** | `{b['quality_status']}` |"
        )
    b100 = results["synthetic_100k_bulk_copy"]
    lines.append(
        f"| Synthetic (100,000 clean events) | — | — | {b100['duration_seconds']:.3f} | "
        f"{b100['events_per_second']:,.1f} | — | `{b100['quality_status']}` |"
    )

    lines.extend([
        "",
        "## 2. Synthetic Data Quality & Deduplication Overhead (Bulk COPY, 50,000 events)",
        "",
        "| Scenario | Received | Inserted | Duplicates | Quarantined | Duration (s) | Events/s | Peak Python (MB) | DQ Status |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    for row in results["synthetic_dq_overhead"]:
        lines.append(
            f"| {row['scenario']} | {row['received']:,} | {row['inserted']:,} | {row['duplicates']:,} | "
            f"{row['rejected']:,} | {row['duration_seconds']:.3f} | {row['events_per_second']:,.1f} | "
            f"{row['peak_python_mb']:.2f} | `{row['quality_status']}` |"
        )

    pub = results["public_gharchive_hour"]
    lines.extend(["", "## 3. Permitted Public Data Benchmark (GH Archive)", ""])
    if pub.get("status") == "success":
        lines.extend([
            f"- Source URI: `{pub['source_uri']}`",
            f"- Received: `{pub['received']:,}` events | Inserted: `{pub['inserted']:,}` | Duplicates: `{pub['duplicates']:,}` | Quarantined: `{pub['rejected']:,}`",
            f"- End-to-end wall time (HTTP download + gunzip + schema contract validation + PostgreSQL COPY + reconciliation): **{pub['duration_seconds']:.3f}s** (**{pub['events_per_second']:,.1f} events/s**)",
            f"- Peak Python heap (`tracemalloc`): `{pub['peak_python_mb']:.2f} MB`",
            f"- Reconciliation (`batch_quality`): `{pub['quality_status']}`",
        ])
    else:
        lines.append(f"- Hour `{pub.get('hour')}` status: `{pub.get('status')}` ({pub.get('error', 'see results.json')})")

    lines.extend([
        "",
        "## How to Reproduce",
        "",
        "```sh",
        "docker compose up -d --build",
        "docker compose exec -T app python benchmarks/run_benchmarks.py",
        "```",
    ])
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    out = run_all()
    out_dir = Path(__file__).resolve().parent
    (out_dir / "results.json").write_text(json.dumps(out, indent=2))
    md = render_markdown(out)
    (out_dir / "RESULTS.md").write_text(md)
    print(md)
