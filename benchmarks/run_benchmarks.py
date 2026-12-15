from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import resource
import sys
import time
import tracemalloc
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import archive, connect, init, ingest, synthetic_stream


def _read_cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def _read_total_ram_gb() -> float | None:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                kb = int(line.split()[1])
                return round(kb / (1024 * 1024), 2)
    except (OSError, ValueError):
        pass
    return None


def _read_process_rss_mb() -> float:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                kb = int(line.split()[1])
                return round(kb / 1024.0, 2)
    except (OSError, ValueError):
        pass
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


def _read_process_max_rss_mb() -> float:
    # On Linux, ru_maxrss is in KiB.
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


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
    rss_before = _read_process_rss_mb()
    tracemalloc.start()
    t0 = time.perf_counter()
    res = ingest(source, batch, records, ingestion_mode=mode, detailed=True)
    elapsed = time.perf_counter() - t0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_after = _read_process_rss_mb()
    max_rss = _read_process_max_rss_mb()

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
        "peak_python_heap_mb": round(peak_bytes / (1024 * 1024), 2),
        "process_rss_before_mb": rss_before,
        "process_rss_after_mb": rss_after,
        "process_max_rss_mb": max_rss,
        "quality_status": quality_status,
    }


def run_all(include_public_hour: str | None = "2026-01-01-0", fresh_public: bool = False) -> dict:
    init()
    with connect() as c:
        pg_version = c.execute("SHOW server_version").fetchone()[0]

    env_info = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python_version": platform.python_version(),
        "postgres_version": pg_version,
        "cpu_model": _read_cpu_model(),
        "cpu_count": os.cpu_count(),
        "total_ram_gb": _read_total_ram_gb(),
        "platform": platform.platform(),
        "containerized": Path("/.dockerenv").exists(),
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

    # Permitted public GH Archive single-hour benchmark
    public_result = {"hour": include_public_hour, "status": "skipped"}
    if include_public_hour:
        if fresh_public:
            _cleanup_source("github")
        try:
            rss_before = _read_process_rss_mb()
            tracemalloc.start()
            t0 = time.perf_counter()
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
            rss_after = _read_process_rss_mb()
            max_rss = _read_process_max_rss_mb()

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
                    "peak_python_heap_mb": round(peak_bytes / (1024 * 1024), 2),
                    "process_rss_before_mb": rss_before,
                    "process_rss_after_mb": rss_after,
                    "process_max_rss_mb": max_rss,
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


def render_svg_chart(results: dict) -> str:
    s10 = results["synthetic_row_vs_copy"][0]
    s50 = results["synthetic_row_vs_copy"][1]
    s100 = results["synthetic_100k_bulk_copy"]
    pub = results["public_gharchive_hour"]

    bars = [
        ("Synthetic 10k · 2.1 Row-by-Row", s10["row_insert"]["events_per_second"], "#64748b"),
        ("Synthetic 10k · 2.2 Bulk COPY", s10["bulk_copy"]["events_per_second"], "#2563eb"),
        ("Synthetic 50k · 2.1 Row-by-Row", s50["row_insert"]["events_per_second"], "#64748b"),
        ("Synthetic 50k · 2.2 Bulk COPY", s50["bulk_copy"]["events_per_second"], "#2563eb"),
        ("Synthetic 100k · 2.2 Bulk COPY", s100["events_per_second"], "#0ea5e9"),
    ]
    if pub.get("status") == "success":
        bars.append((f"Public GH Archive ({pub['hour']})", pub["events_per_second"], "#10b981"))

    max_eps = max(b[1] for b in bars) * 1.15
    bar_rows = []
    y = 78
    for label, eps, color in bars:
        w = int((eps / max_eps) * 440)
        bar_rows.append(
            f'<text x="24" y="{y + 15}" font-size="12" fill="#e2e8f0">{label}</text>'
            f'<rect x="265" y="{y}" width="{w}" height="22" rx="4" fill="{color}"/>'
            f'<text x="{273 + w}" y="{y + 15}" font-size="12" font-weight="600" fill="#f8fafc">{eps:,.1f} ev/s</text>'
        )
        y += 34

    # Memory comparison panel (Python heap vs total worker RSS)
    mem_items = [
        ("Synth 50k COPY", s50["bulk_copy"]["peak_python_heap_mb"], s50["bulk_copy"]["process_rss_after_mb"]),
        ("Synth 100k COPY", s100["peak_python_heap_mb"], s100["process_rss_after_mb"]),
    ]
    if pub.get("status") == "success":
        mem_items.append(("GH Archive 137k", pub["peak_python_heap_mb"], pub["process_rss_after_mb"]))

    max_mb = max(max(m[1], m[2]) for m in mem_items) * 1.2
    mem_rows = []
    my = 342
    for label, heap_mb, rss_mb in mem_items:
        hw = max(6, int((heap_mb / max_mb) * 440))
        rw = max(6, int((rss_mb / max_mb) * 440))
        mem_rows.append(
            f'<text x="24" y="{my + 13}" font-size="12" fill="#e2e8f0">{label}</text>'
            f'<rect x="265" y="{my}" width="{hw}" height="11" rx="3" fill="#38bdf8"/>'
            f'<text x="{272 + hw}" y="{my + 10}" font-size="11" fill="#7dd3fc">Python heap: {heap_mb:.2f} MB</text>'
            f'<rect x="265" y="{my + 15}" width="{rw}" height="11" rx="3" fill="#a855f7"/>'
            f'<text x="{272 + rw}" y="{my + 25}" font-size="11" fill="#d8b4fe">Process RSS: {rss_mb:.2f} MB</text>'
        )
        my += 40

    height = my + 34
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 840 {height}" font-family="ui-sans-serif, system-ui, -apple-system, sans-serif">
  <rect width="840" height="{height}" rx="12" fill="#0f172a"/>
  <text x="24" y="34" font-size="17" font-weight="700" fill="#f8fafc">TalentGraph 2.2 — Measured Ingestion Throughput &amp; Memory Profile</text>
  <text x="24" y="54" font-size="12" fill="#94a3b8">PostgreSQL {results["environment"]["postgres_version"].split()[0]} · Python {results["environment"]["python_version"]} · Synthetic vs Permitted Public GH Archive</text>
  {"".join(bar_rows)}
  <line x1="24" y1="300" x2="816" y2="300" stroke="#1e293b" stroke-width="1"/>
  <text x="24" y="324" font-size="14" font-weight="700" fill="#f8fafc">Worker Memory Profile: Python Heap (tracemalloc) vs Total Process RSS (VmRSS)</text>
  {"".join(mem_rows)}
  <text x="24" y="{height - 12}" font-size="11" fill="#64748b">Note: Process RSS includes Python runtime, psycopg/libpq C extensions, and gzip buffers; PostgreSQL server memory is in a separate container.</text>
</svg>
'''


def render_markdown(results: dict) -> str:
    env = results["environment"]
    lines = [
        "# TalentGraph 2.2 Reproducible Performance Benchmarks",
        "",
        "All measurements below were collected directly against PostgreSQL inside the Docker Compose environment using `benchmarks/run_benchmarks.py`. Synthetic datasets and public GH Archive datasets are explicitly separated and labelled.",
        "",
        "![Measured Benchmark Chart](../docs/benchmarks_chart.svg)",
        "",
        "## Hardware & Runtime Environment",
        f"- Timestamp (UTC): `{env['timestamp_utc']}`",
        f"- CPU Model: `{env['cpu_model']}`",
        f"- CPU Cores Visible: `{env['cpu_count']}`",
        f"- Host RAM: `{env['total_ram_gb']} GB`",
        f"- OS / Platform: `{env['platform']}` (Docker container: `{env['containerized']}`)",
        f"- Python: `{env['python_version']}`",
        f"- PostgreSQL: `{env['postgres_version']}`",
        "",
        "## Methodology & Memory Definitions",
        "- **Workload isolation:** Every synthetic benchmark runs in its own unique source namespace (`bench_*`), executes full schema-contract validation, staging, deduplication, lineage manifest creation, and `batch_quality` reconciliation, and cleans up its namespace afterward.",
        "- **Public workload:** Streams `https://data.gharchive.org/2026-01-01-0.json.gz` over HTTPS with on-the-fly `gzip` decompression, SHA-256 input hashing, contract validation, chunked `COPY` (`chunk_size=10,000`), and atomic merge.",
        "- **Python Heap (`tracemalloc`):** Peak Python-allocated object memory during the ingestion call only. Excludes the Python interpreter baseline, C extensions (`psycopg`/`libpq`, `zlib`), and OS page cache.",
        "- **Total Process RSS (`VmRSS` / `ru_maxrss`):** Resident physical memory of the entire Python worker process (interpreter + C extensions + stream buffers). PostgreSQL server memory runs in the separate `db` container and is not included in worker RSS.",
        "",
        "## 1. Synthetic Ingestion: 2.1 Row-by-Row INSERT vs 2.2 Bulk COPY + Staging CTE",
        "",
        "| Dataset | 2.1 Row-by-Row (s) | 2.1 Events/s | 2.2 Bulk COPY (s) | 2.2 Events/s | Speedup | COPY Python Heap (MB) | COPY Process RSS (MB) | DQ Status |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for item in results["synthetic_row_vs_copy"]:
        r = item["row_insert"]
        b = item["bulk_copy"]
        lines.append(
            f"| {item['dataset']} | {r['duration_seconds']:.3f} | {r['events_per_second']:,.1f} | "
            f"{b['duration_seconds']:.3f} | {b['events_per_second']:,.1f} | **{item['speedup_x']}x** | "
            f"{b['peak_python_heap_mb']:.2f} | {b['process_rss_after_mb']:.2f} | `{b['quality_status']}` |"
        )
    b100 = results["synthetic_100k_bulk_copy"]
    lines.append(
        f"| Synthetic (100,000 clean events) | — | — | {b100['duration_seconds']:.3f} | "
        f"{b100['events_per_second']:,.1f} | — | {b100['peak_python_heap_mb']:.2f} | {b100['process_rss_after_mb']:.2f} | `{b100['quality_status']}` |"
    )

    lines.extend([
        "",
        "## 2. Synthetic Data Quality & Deduplication Overhead (Bulk COPY, 50,000 events)",
        "",
        "| Scenario | Received | Inserted | Duplicates | Quarantined | Duration (s) | Events/s | Python Heap (MB) | Process RSS (MB) | DQ Status |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    for row in results["synthetic_dq_overhead"]:
        lines.append(
            f"| {row['scenario']} | {row['received']:,} | {row['inserted']:,} | {row['duplicates']:,} | "
            f"{row['rejected']:,} | {row['duration_seconds']:.3f} | {row['events_per_second']:,.1f} | "
            f"{row['peak_python_heap_mb']:.2f} | {row['process_rss_after_mb']:.2f} | `{row['quality_status']}` |"
        )

    pub = results["public_gharchive_hour"]
    lines.extend(["", "## 3. Permitted Public Data Benchmark (GH Archive)", ""])
    if pub.get("status") == "success":
        lines.extend([
            f"- Source URI: `{pub['source_uri']}`",
            f"- Received: `{pub['received']:,}` events | Inserted: `{pub['inserted']:,}` | Duplicates: `{pub['duplicates']:,}` | Quarantined: `{pub['rejected']:,}`",
            f"- End-to-end wall time (HTTPS download + gunzip + schema contract validation + PostgreSQL COPY + reconciliation): **{pub['duration_seconds']:.3f}s** (**{pub['events_per_second']:,.1f} events/s**)",
            f"- Peak Python heap (`tracemalloc`): `{pub['peak_python_heap_mb']:.2f} MB`",
            f"- Total Python worker RSS (`VmRSS` after ingest / `ru_maxrss` high-water): `{pub['process_rss_after_mb']:.2f} MB` / `{pub['process_max_rss_mb']:.2f} MB`",
            f"- Reconciliation (`batch_quality`): `{pub['quality_status']}`",
        ])
    else:
        lines.append(f"- Hour `{pub.get('hour')}` status: `{pub.get('status')}` ({pub.get('error', 'see results.json')})")

    lines.extend([
        "",
        "## Benchmark Limitations",
        "- Single-run measurements on a single Docker host (shared local disk/loopback network); production throughput depends on disk IOPS, WAL settings, network latency to `data.gharchive.org`, and concurrent analytical query load.",
        "- Public GH Archive wall time includes external HTTPS download latency, which varies with network conditions.",
        "- Worker RSS (`VmRSS`) reflects only the Python ingestion container; PostgreSQL shared buffers and WAL I/O reside in the `db` container.",
        "",
        "## How to Reproduce",
        "",
        "```sh",
        "docker compose up -d --build",
        "docker compose exec -T app python benchmarks/run_benchmarks.py --fresh-public",
        "```",
    ])
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    fresh = "--fresh-public" in sys.argv
    out = run_all(fresh_public=fresh)
    out_dir = Path(__file__).resolve().parent
    repo_root = out_dir.parent
    (out_dir / "results.json").write_text(json.dumps(out, indent=2))
    (repo_root / "docs" / "benchmarks_chart.svg").write_text(render_svg_chart(out))
    md = render_markdown(out)
    (out_dir / "RESULTS.md").write_text(md)
    print(md)
