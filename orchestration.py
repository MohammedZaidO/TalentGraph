import argparse
from datetime import datetime, timezone
import json
import os

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run

from dq_report import build_dq_report
from pipeline import _log_audit, archive, connect, demo, init, ingest, next_incremental_hours
from recovery import replay_batch


def _start_orchestration_run(flow_name: str, source: str) -> int:
    prefect_id = str(getattr(flow_run, "id", None) or "")
    with connect() as c:
        row = c.execute(
            """
            INSERT INTO orchestration_runs(flow_name, flow_run_id, source, status)
            VALUES (%s, %s, %s, 'running')
            RETURNING id
            """,
            (flow_name, prefect_id or None, source),
        ).fetchone()
    return int(row[0])


def _finish_orchestration_run(
    orch_id: int,
    *,
    status: str,
    batches_attempted: int,
    batches_succeeded: int,
    batches_failed: int,
    summary: dict,
    source: str,
    flow_name: str,
):
    with connect() as c:
        c.execute(
            """
            UPDATE orchestration_runs
            SET status = %s,
                batches_attempted = %s,
                batches_succeeded = %s,
                batches_failed = %s,
                ended_at = now(),
                summary = %s::jsonb
            WHERE id = %s
            """,
            (status, batches_attempted, batches_succeeded, batches_failed, json.dumps(summary, default=str), orch_id),
        )
        _log_audit(
            c,
            "prefect_flow_completed",
            source,
            flow_name,
            None,
            "prefect",
            {
                "orchestration_run_id": orch_id,
                "status": status,
                "batches_attempted": batches_attempted,
                "batches_succeeded": batches_succeeded,
                "batches_failed": batches_failed,
            },
        )


@task(name="init-warehouse", retries=2, retry_delay_seconds=3)
def init_warehouse_task() -> str:
    logger = get_run_logger()
    init()
    logger.info("Warehouse schema and active schema contracts verified.")
    return "initialized"


@task(name="ingest-batch", retries=2, retry_delay_seconds=5)
def ingest_batch_task(source: str, batch: str, records_factory, source_uri: str | None = None) -> dict:
    logger = get_run_logger()
    result = ingest(
        source,
        batch,
        records_factory(),
        source_uri=source_uri,
        actor="prefect",
        detailed=True,
    )
    logger.info("Batch %s/%s finished: %s", source, batch, result.get("status"))
    return result


@task(name="evaluate-data-quality", retries=1, retry_delay_seconds=2)
def evaluate_dq_task(source: str, strict_gate: bool = False) -> dict:
    logger = get_run_logger()
    report = build_dq_report(source)
    fail_batches = report["reconciliation"]["fail_batches"]
    sla_status = report["freshness"]["sla"]["sla_status"]
    logger.info(
        "DQ report for %s: pass=%s warn=%s fail=%s freshness=%s",
        source,
        report["reconciliation"]["pass_batches"],
        report["reconciliation"]["warn_batches"],
        fail_batches,
        sla_status,
    )
    if strict_gate and fail_batches > 0:
        raise RuntimeError(f"Data quality gate failed for {source}: {fail_batches} failed batches")
    return report


@flow(name="talentgraph-demo-pipeline")
def talentgraph_demo_flow(batch: str = "v2", strict_dq_gate: bool = False) -> dict:
    init_warehouse_task()
    orch_id = _start_orchestration_run("talentgraph-demo-pipeline", "demo")
    attempted = succeeded = failed = 0
    try:
        attempted = 1
        result = ingest_batch_task("demo", batch, demo, source_uri=f"synthetic://demo/{batch}")
        succeeded = 1
        dq = evaluate_dq_task("demo", strict_gate=strict_dq_gate)
        summary = {"ingest": result, "reconciliation": dq["reconciliation"], "freshness": dq["freshness"]["sla"]}
        _finish_orchestration_run(
            orch_id,
            status="success",
            batches_attempted=attempted,
            batches_succeeded=succeeded,
            batches_failed=failed,
            summary=summary,
            source="demo",
            flow_name="talentgraph-demo-pipeline",
        )
        return {"orchestration_run_id": orch_id, "status": "success", **summary}
    except Exception as exc:
        failed = 1
        _finish_orchestration_run(
            orch_id,
            status="failed",
            batches_attempted=attempted,
            batches_succeeded=succeeded,
            batches_failed=failed,
            summary={"error": type(exc).__name__, "detail": str(exc)[:200]},
            source="demo",
            flow_name="talentgraph-demo-pipeline",
        )
        raise


@flow(name="talentgraph-incremental-github")
def talentgraph_incremental_flow(
    hours: list[str] | None = None,
    max_hours: int = 4,
    default_start_hour: str | None = None,
    strict_dq_gate: bool = False,
) -> dict:
    init_warehouse_task()
    orch_id = _start_orchestration_run("talentgraph-incremental-github", "github")
    target_hours = hours if hours is not None else next_incremental_hours(
        source="github",
        max_hours=max_hours,
        default_start_hour=default_start_hour,
    )
    results = []
    succeeded = failed = 0
    for hour in target_hours:
        try:
            res = ingest_batch_task(
                "github",
                hour,
                lambda h=hour: archive(h),
                source_uri=f"https://data.gharchive.org/{hour}.json.gz",
            )
            results.append({"batch": hour, "result": res})
            succeeded += 1
        except Exception as exc:
            results.append({"batch": hour, "error": type(exc).__name__})
            failed += 1

    dq = evaluate_dq_task("github", strict_gate=strict_dq_gate)
    status = "success" if failed == 0 else ("partial" if succeeded > 0 else "failed")
    summary = {
        "hours": target_hours,
        "results": results,
        "reconciliation": dq["reconciliation"],
        "freshness": dq["freshness"]["sla"],
    }
    _finish_orchestration_run(
        orch_id,
        status=status,
        batches_attempted=len(target_hours),
        batches_succeeded=succeeded,
        batches_failed=failed,
        summary=summary,
        source="github",
        flow_name="talentgraph-incremental-github",
    )
    return {"orchestration_run_id": orch_id, "status": status, **summary}


@flow(name="talentgraph-replay-batch")
def talentgraph_replay_flow(source: str, batch: str, supersede_existing: bool = False) -> dict:
    init_warehouse_task()
    orch_id = _start_orchestration_run("talentgraph-replay-batch", source)
    try:
        factory = demo if source == "demo" else (lambda: archive(batch))
        result = replay_batch(
            source,
            batch,
            factory,
            supersede_existing=supersede_existing,
            actor="prefect",
        )
        dq = evaluate_dq_task(source, strict_gate=False)
        summary = {"replay": result, "reconciliation": dq["reconciliation"]}
        _finish_orchestration_run(
            orch_id,
            status="success",
            batches_attempted=1,
            batches_succeeded=1,
            batches_failed=0,
            summary=summary,
            source=source,
            flow_name="talentgraph-replay-batch",
        )
        return {"orchestration_run_id": orch_id, "status": "success", **summary}
    except Exception as exc:
        _finish_orchestration_run(
            orch_id,
            status="failed",
            batches_attempted=1,
            batches_succeeded=0,
            batches_failed=1,
            summary={"error": type(exc).__name__, "detail": str(exc)[:200]},
            source=source,
            flow_name="talentgraph-replay-batch",
        )
        raise


@flow(name="talentgraph-health-audit")
def talentgraph_health_audit_flow(sources: list[str] | None = None) -> dict:
    init_warehouse_task()
    target_sources = sources or ["demo", "github"]
    reports = {}
    for src in target_sources:
        orch_id = _start_orchestration_run("talentgraph-health-audit", src)
        dq = evaluate_dq_task(src, strict_gate=False)
        summary = {
            "reconciliation": dq["reconciliation"],
            "freshness": dq["freshness"]["sla"],
            "quarantine": dq["quarantine"]["summary"],
            "audited_at": datetime.now(timezone.utc).isoformat(),
        }
        _finish_orchestration_run(
            orch_id,
            status="success",
            batches_attempted=0,
            batches_succeeded=0,
            batches_failed=0,
            summary=summary,
            source=src,
            flow_name="talentgraph-health-audit",
        )
        reports[src] = summary
    return reports


if __name__ == "__main__":
    os.environ.setdefault("PREFECT_LOGGING_LEVEL", "INFO")
    parser = argparse.ArgumentParser(description="TalentGraph 2.2 Prefect Orchestration CLI")
    parser.add_argument("--flow", choices=["demo", "incremental", "replay", "health"], default="demo")
    parser.add_argument("--source", choices=["demo", "github"], default="demo")
    parser.add_argument("--batch", default="v2")
    parser.add_argument("--hours", nargs="*", help="Explicit UTC hours (YYYY-MM-DD-H) for incremental flow")
    parser.add_argument("--max-hours", type=int, default=4)
    parser.add_argument("--supersede", action="store_true")
    args = parser.parse_args()

    if args.flow == "demo":
        out = talentgraph_demo_flow(batch=args.batch)
    elif args.flow == "incremental":
        out = talentgraph_incremental_flow(hours=args.hours, max_hours=args.max_hours)
    elif args.flow == "replay":
        out = talentgraph_replay_flow(source=args.source, batch=args.batch, supersede_existing=args.supersede)
    else:
        out = talentgraph_health_audit_flow()
    print(json.dumps(out, default=str, indent=2))
