from fastapi.testclient import TestClient

from app import app


def test_api_endpoints_end_to_end():
    with TestClient(app) as client:
        # Dashboard HTML
        r = client.get("/")
        assert r.status_code == 200
        assert "TalentGraph" in r.text

        # Overview
        ov = client.get("/api/overview?source=demo").json()
        assert ov["metrics"]["events"] == 10000
        assert ov["metrics"]["developers"] > 0

        # Health
        hl = client.get("/api/health?source=demo").json()
        assert hl["summary"]["successful"] >= 1
        assert hl["runs"][0]["duration_seconds"] > 0
        assert hl["runs"][0]["events_per_second"] > 0
        assert "freshness_sla" in hl
        assert "checkpoints" in hl
        assert "orchestration" in hl

        # Quality
        ql = client.get("/api/quality?source=demo").json()
        assert ql["contract"]["version"] == "2.2"
        assert ql["reconciliation"]["fail_batches"] == 0
        assert len(ql["batches"]) >= 1

        # Lineage & detail
        ln = client.get("/api/lineage?source=demo").json()
        assert ln["pipeline_version"] == "2.2.0"
        assert len(ln["manifests"]) >= 1
        run_id = ln["manifests"][0]["run_id"]
        detail = client.get(f"/api/lineage/{run_id}").json()
        assert detail["batch"]["run_id"] == run_id

        # Trends
        tr = client.get("/api/trends?source=demo").json()
        assert len(tr["ecosystems"]) >= 1
        assert "methodology" in tr

        # Quarantine
        qr = client.get("/api/quarantine?source=demo").json()
        assert "summary" in qr
        assert "records" in qr

        # Developers search
        devs = client.get("/api/developers?source=demo&q=demo-dev-1&limit=10").json()
        assert len(devs) >= 1

        # Prometheus metrics
        metrics = client.get("/metrics")
        assert metrics.status_code == 200
        assert 'talentgraph_events_total{source="demo"} 10000' in metrics.text
