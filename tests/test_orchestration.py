import os

from orchestration import talentgraph_demo_flow, talentgraph_health_audit_flow
from pipeline import connect


def test_prefect_demo_and_health_flows():
    os.environ.setdefault("PREFECT_LOGGING_LEVEL", "WARNING")
    demo_result = talentgraph_demo_flow(batch="v2", strict_dq_gate=True)
    assert demo_result["status"] == "success"
    assert demo_result["orchestration_run_id"] > 0

    audit_result = talentgraph_health_audit_flow(sources=["demo"])
    assert "demo" in audit_result
    assert audit_result["demo"]["reconciliation"]["fail_batches"] == 0

    with connect() as c:
        count = c.execute(
            "SELECT count(*) FROM orchestration_runs WHERE flow_name IN ('talentgraph-demo-pipeline', 'talentgraph-health-audit') AND status='success'"
        ).fetchone()[0]
        assert count >= 2
