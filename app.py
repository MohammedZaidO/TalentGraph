from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse
from pydantic import BaseModel
from psycopg.rows import dict_row

from contracts import EVENT_CONTRACT_HASH, EVENT_CONTRACT_NAME, EVENT_CONTRACT_VERSION, PIPELINE_VERSION
from dq_report import build_dq_report, evaluate_freshness
from pipeline import archive, connect, demo, init, ingest
from recovery import replay_batch, resolve_quarantine


@asynccontextmanager
async def lifespan(app):
    init()
    ingest("demo", "v2", demo())
    yield


app = FastAPI(title="TalentGraph", version=PIPELINE_VERSION, lifespan=lifespan)


def query(sql, args=()):
    with connect() as c:
        with c.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, args)
            return cur.fetchall()


class QuarantineResolutionRequest(BaseModel):
    resolution: str = "ignored"
    actor: str = "dashboard_operator"


class ReplayRequest(BaseModel):
    source: str = "demo"
    batch: str = "v2"
    supersede_existing: bool = False
    actor: str = "api_operator"


@app.get("/api/overview")
def overview(source: str = Query("demo", pattern="^(demo|github)$")):
    return {
        "metrics": query(
            "SELECT count(*) events,count(DISTINCT actor_id) developers,count(DISTINCT repo) repositories,count(DISTINCT kind) event_types FROM events WHERE source=%s",
            (source,),
        )[0],
        "activity": query(
            "SELECT occurred::date AS day,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 1",
            (source,),
        ),
        "types": query(
            "SELECT kind,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 2 DESC",
            (source,),
        ),
        "repos": query(
            "SELECT repo,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 2 DESC LIMIT 10",
            (source,),
        ),
        "runs": query("SELECT * FROM runs WHERE source=%s ORDER BY id DESC LIMIT 20", (source,)),
        "quality": query(
            "SELECT count(*) FILTER (WHERE login='') missing_login,count(*) FILTER (WHERE repo='') missing_repo,count(*)-count(DISTINCT id) duplicate_ids,max(occurred) latest_event FROM events WHERE source=%s",
            (source,),
        )[0],
    }


@app.get("/api/health")
def health(source: str = Query("demo", pattern="^(demo|github)$")):
    latest_row = query("SELECT max(occurred) AS latest_event FROM events WHERE source=%s", (source,))[0]
    return {
        "runs": query("SELECT * FROM run_health WHERE source=%s ORDER BY id DESC LIMIT 20", (source,)),
        "rejections": query(
            "SELECT reason,count(*) AS total FROM rejected_records JOIN runs ON runs.id=rejected_records.run_id WHERE source=%s GROUP BY reason ORDER BY total DESC",
            (source,),
        ),
        "summary": query(
            """
            SELECT
                count(*) AS batches,
                count(*) FILTER (WHERE status='success') AS successful,
                count(*) FILTER (WHERE status='failed') AS failed,
                count(*) FILTER (WHERE status='superseded') AS superseded,
                coalesce(sum(received) FILTER (WHERE status='success'),0) AS processed,
                coalesce(sum(rejected) FILTER (WHERE status='success'),0) AS rejected,
                coalesce(sum(duplicates),0) AS duplicates,
                round(avg(events_per_second) FILTER (WHERE status='success')::numeric, 1) AS avg_events_per_second
            FROM run_health
            WHERE source=%s
            """,
            (source,),
        )[0],
        "freshness_sla": evaluate_freshness(source, latest_row["latest_event"]),
        "checkpoints": query(
            "SELECT * FROM ingestion_checkpoints WHERE source=%s ORDER BY updated_at DESC",
            (source,),
        ),
        "orchestration": query(
            "SELECT * FROM orchestration_runs WHERE source=%s ORDER BY id DESC LIMIT 15",
            (source,),
        ),
    }


@app.get("/api/quality")
def quality(source: str = Query("demo", pattern="^(demo|github)$")):
    report = build_dq_report(source)
    return {
        "batches": report["batches"],
        "freshness": {
            "latest_event": report["freshness"]["latest_event"],
            "latest_traced_event": report["freshness"]["latest_traced_event"],
            "total_events": report["freshness"]["total_events"],
            "traced_events": report["freshness"]["traced_events"],
        },
        "freshness_sla": report["freshness"]["sla"],
        "contract": report["contract"],
        "reconciliation": report["reconciliation"],
        "quarantine": report["quarantine"],
    }


@app.get("/api/lineage")
def lineage(source: str = Query("demo", pattern="^(demo|github)$"), limit: int = Query(20, ge=1, le=100)):
    return {
        "pipeline_version": PIPELINE_VERSION,
        "contract": {
            "name": EVENT_CONTRACT_NAME,
            "version": EVENT_CONTRACT_VERSION,
            "hash": EVENT_CONTRACT_HASH,
        },
        "manifests": query(
            "SELECT * FROM batch_lineage WHERE source=%s ORDER BY run_id DESC LIMIT %s",
            (source, limit),
        ),
        "checkpoints": query(
            "SELECT * FROM ingestion_checkpoints WHERE source=%s ORDER BY updated_at DESC",
            (source,),
        ),
        "audit": query(
            "SELECT * FROM audit_log WHERE source=%s ORDER BY id DESC LIMIT %s",
            (source, limit),
        ),
    }


@app.get("/api/lineage/{run_id}")
def lineage_detail(run_id: int):
    rows = query("SELECT * FROM batch_lineage WHERE run_id=%s", (run_id,))
    if not rows:
        raise HTTPException(status_code=404, detail="Run not found")
    return {
        "batch": rows[0],
        "audit": query("SELECT * FROM audit_log WHERE run_id=%s ORDER BY id ASC", (run_id,)),
        "quarantine_sample": query(
            "SELECT id, record_number, reason, contract_version, raw_hash, sanitized_payload, resolution, quarantined_at FROM quarantine_records WHERE run_id=%s ORDER BY record_number ASC LIMIT 25",
            (run_id,),
        ),
    }


@app.get("/api/quarantine")
def quarantine(
    source: str = Query("demo", pattern="^(demo|github)$"),
    resolution: str = Query("all", pattern="^(all|pending|ignored|replayed|fixed)$"),
    limit: int = Query(50, ge=1, le=200),
):
    if resolution == "all":
        records = query(
            """
            SELECT id, run_id, source, batch, record_number, reason, contract_version,
                   raw_hash, sanitized_payload, quarantined_at, resolved_at, resolution
            FROM quarantine_records
            WHERE source=%s
            ORDER BY id DESC
            LIMIT %s
            """,
            (source, limit),
        )
    else:
        records = query(
            """
            SELECT id, run_id, source, batch, record_number, reason, contract_version,
                   raw_hash, sanitized_payload, quarantined_at, resolved_at, resolution
            FROM quarantine_records
            WHERE source=%s AND resolution=%s
            ORDER BY id DESC
            LIMIT %s
            """,
            (source, resolution, limit),
        )
    summary = query(
        """
        SELECT
            count(*) AS total,
            count(*) FILTER (WHERE resolution='pending') AS pending,
            count(*) FILTER (WHERE resolution<>'pending') AS resolved
        FROM quarantine_records
        WHERE source=%s
        """,
        (source,),
    )[0]
    return {"summary": summary, "records": records}


@app.post("/api/quarantine/{quarantine_id}/resolve")
def resolve_quarantine_endpoint(quarantine_id: int, body: QuarantineResolutionRequest):
    try:
        updated = resolve_quarantine(quarantine_id, resolution=body.resolution, actor=body.actor)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=404, detail="Quarantine record not found")
    return updated


@app.post("/api/replay")
def replay_endpoint(body: ReplayRequest):
    if body.source not in ("demo", "github"):
        raise HTTPException(status_code=400, detail="source must be 'demo' or 'github'")
    try:
        factory = demo if body.source == "demo" else (lambda: archive(body.batch))
        return replay_batch(
            body.source,
            body.batch,
            factory,
            supersede_existing=body.supersede_existing,
            actor=body.actor,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Replay failed: {type(exc).__name__}") from exc


@app.get("/api/trends")
def trends(source: str = Query("demo", pattern="^(demo|github)$")):
    return {
        "methodology": "Repository ecosystem signals derived via deterministic repo-name regex heuristics; synthetic demo repositories are explicitly labelled.",
        "ecosystems": query(
            "SELECT ecosystem, events, developers, repositories, last_seen FROM technology_trends WHERE source=%s ORDER BY events DESC",
            (source,),
        ),
        "daily_by_kind": query(
            """
            SELECT occurred::date AS day, kind, count(*) AS total
            FROM events
            WHERE source=%s
            GROUP BY 1, 2
            ORDER BY 1 ASC, 3 DESC
            """,
            (source,),
        ),
        "top_contributors": query(
            """
            SELECT login, actor_id, events, repositories, last_seen
            FROM developers
            WHERE source=%s
            ORDER BY events DESC, actor_id ASC
            LIMIT 10
            """,
            (source,),
        ),
    }


@app.get("/api/developers")
def developers(
    source: str = Query("demo", pattern="^(demo|github)$"),
    q: str = "",
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    return query(
        "SELECT * FROM developers WHERE source=%s AND login ILIKE %s ORDER BY events DESC,actor_id LIMIT %s OFFSET %s",
        (source, "%" + q + "%", limit, offset),
    )


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    lines = [
        "# HELP talentgraph_events_total Total committed events in warehouse by source",
        "# TYPE talentgraph_events_total gauge",
    ]
    for row in query("SELECT source, count(*) AS total FROM events GROUP BY source ORDER BY source"):
        lines.append(f'talentgraph_events_total{{source="{row["source"]}"}} {row["total"]}')

    lines.extend([
        "# HELP talentgraph_runs_total Total ingestion runs by source and status",
        "# TYPE talentgraph_runs_total gauge",
    ])
    for row in query("SELECT source, status, count(*) AS total FROM runs GROUP BY source, status ORDER BY source, status"):
        lines.append(f'talentgraph_runs_total{{source="{row["source"]}",status="{row["status"]}"}} {row["total"]}')

    lines.extend([
        "# HELP talentgraph_batch_quality_total Batches by source and reconciliation quality status",
        "# TYPE talentgraph_batch_quality_total gauge",
    ])
    for row in query(
        "SELECT source, quality_status, count(*) AS total FROM batch_quality GROUP BY source, quality_status ORDER BY source, quality_status"
    ):
        lines.append(
            f'talentgraph_batch_quality_total{{source="{row["source"]}",quality_status="{row["quality_status"]}"}} {row["total"]}'
        )

    lines.extend([
        "# HELP talentgraph_quarantine_pending Pending quarantined records by source",
        "# TYPE talentgraph_quarantine_pending gauge",
    ])
    for row in query(
        "SELECT source, count(*) FILTER (WHERE resolution='pending') AS pending FROM quarantine_records GROUP BY source ORDER BY source"
    ):
        lines.append(f'talentgraph_quarantine_pending{{source="{row["source"]}"}} {row["pending"]}')

    lines.extend([
        "# HELP talentgraph_latest_event_lag_seconds Seconds since latest committed event by source",
        "# TYPE talentgraph_latest_event_lag_seconds gauge",
    ])
    now_utc = datetime.now(timezone.utc)
    for row in query("SELECT source, max(occurred) AS latest_event FROM events GROUP BY source ORDER BY source"):
        if row["latest_event"]:
            lag = max(0.0, (now_utc - row["latest_event"].astimezone(timezone.utc)).total_seconds())
            lines.append(f'talentgraph_latest_event_lag_seconds{{source="{row["source"]}"}} {lag:.2f}')

    return "\n".join(lines) + "\n"


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return Path(__file__).with_name("dashboard.html").read_text()
