from datetime import datetime, timezone
from psycopg.rows import dict_row

from contracts import EVENT_CONTRACT_HASH, EVENT_CONTRACT_NAME, EVENT_CONTRACT_VERSION
from pipeline import connect

FRESHNESS_PASS_HOURS = 24.0
FRESHNESS_WARN_HOURS = 72.0


def evaluate_freshness(source: str, latest_event: datetime | None, now: datetime | None = None) -> dict:
    if latest_event is None:
        return {
            "latest_event": None,
            "lag_hours": None,
            "sla_status": "EMPTY",
            "pass_threshold_hours": FRESHNESS_PASS_HOURS,
            "warn_threshold_hours": FRESHNESS_WARN_HOURS,
        }
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ev = latest_event.astimezone(timezone.utc)
    lag_hours = round(max(0.0, (ref - ev).total_seconds() / 3600.0), 2)
    if source == "demo":
        sla_status = "SYNTHETIC_FIXED"
    elif lag_hours <= FRESHNESS_PASS_HOURS:
        sla_status = "PASS"
    elif lag_hours <= FRESHNESS_WARN_HOURS:
        sla_status = "WARN"
    else:
        sla_status = "STALE"
    return {
        "latest_event": ev.isoformat(),
        "lag_hours": lag_hours,
        "sla_status": sla_status,
        "pass_threshold_hours": FRESHNESS_PASS_HOURS,
        "warn_threshold_hours": FRESHNESS_WARN_HOURS,
    }


def build_dq_report(source: str = "demo") -> dict:
    with connect() as c:
        with c.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM batch_quality WHERE source=%s ORDER BY id DESC LIMIT 20", (source,))
            batches = cur.fetchall()

            cur.execute(
                """
                SELECT
                    max(occurred) AS latest_event,
                    max(occurred) FILTER (WHERE run_id IS NOT NULL) AS latest_traced_event,
                    count(*) AS total_events,
                    count(*) FILTER (WHERE run_id IS NOT NULL) AS traced_events
                FROM events
                WHERE source=%s
                """,
                (source,),
            )
            freshness_row = cur.fetchone()

            cur.execute(
                """
                SELECT
                    count(*) AS total_batches,
                    count(*) FILTER (WHERE quality_status = 'PASS') AS pass_batches,
                    count(*) FILTER (WHERE quality_status = 'WARN') AS warn_batches,
                    count(*) FILTER (WHERE quality_status = 'FAIL') AS fail_batches,
                    coalesce(sum(received), 0) AS total_received,
                    coalesce(sum(inserted), 0) AS total_inserted,
                    coalesce(sum(rejected), 0) AS total_rejected,
                    coalesce(sum(duplicate_count), 0) AS total_duplicates
                FROM batch_quality
                WHERE source=%s
                """,
                (source,),
            )
            reconciliation = cur.fetchone()

            cur.execute(
                """
                SELECT
                    count(*) AS total_quarantined,
                    count(*) FILTER (WHERE resolution = 'pending') AS pending,
                    count(*) FILTER (WHERE resolution <> 'pending') AS resolved
                FROM quarantine_records
                WHERE source=%s
                """,
                (source,),
            )
            quarantine_summary = cur.fetchone()

            cur.execute(
                """
                SELECT reason, count(*) AS total
                FROM quarantine_records
                WHERE source=%s
                GROUP BY reason
                ORDER BY total DESC
                LIMIT 10
                """,
                (source,),
            )
            quarantine_reasons = cur.fetchall()

    freshness_sla = evaluate_freshness(source, freshness_row["latest_event"])
    return {
        "source": source,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "contract": {
            "name": EVENT_CONTRACT_NAME,
            "version": EVENT_CONTRACT_VERSION,
            "hash": EVENT_CONTRACT_HASH,
        },
        "freshness": {
            "latest_event": freshness_row["latest_event"],
            "latest_traced_event": freshness_row["latest_traced_event"],
            "total_events": freshness_row["total_events"],
            "traced_events": freshness_row["traced_events"],
            "sla": freshness_sla,
        },
        "reconciliation": reconciliation,
        "quarantine": {
            "summary": quarantine_summary,
            "reasons": quarantine_reasons,
        },
        "batches": batches,
    }


def render_markdown_report(report: dict) -> str:
    rec = report["reconciliation"]
    q = report["quarantine"]["summary"]
    sla = report["freshness"]["sla"]
    lines = [
        f"# TalentGraph 2.2 Data Quality Report (`{report['source']}`)",
        "",
        f"- Generated at: `{report['generated_at']}`",
        f"- Active contract: `{report['contract']['name']}@{report['contract']['version']}` (`{report['contract']['hash'][:12]}...`)",
        f"- Freshness SLA: **{sla['sla_status']}** (latest event: `{sla['latest_event']}`, lag: `{sla['lag_hours']}` h)",
        "",
        "## Batch Reconciliation Summary",
        f"- Total batches: {rec['total_batches']} (PASS: {rec['pass_batches']}, WARN: {rec['warn_batches']}, FAIL: {rec['fail_batches']})",
        f"- Records: received={rec['total_received']}, inserted={rec['total_inserted']}, rejected={rec['total_rejected']}, duplicates={rec['total_duplicates']}",
        "",
        "## Quarantine Summary",
        f"- Quarantined records: {q['total_quarantined']} (pending: {q['pending']}, resolved: {q['resolved']})",
    ]
    if report["quarantine"]["reasons"]:
        lines.append("- Top rejection reasons: " + ", ".join(f"{r['reason']}={r['total']}" for r in report["quarantine"]["reasons"]))
    return "\n".join(lines)
