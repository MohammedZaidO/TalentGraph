from datetime import datetime, timedelta, timezone
import uuid

import pytest

from dq_report import build_dq_report, evaluate_freshness
from pipeline import connect, hours_between, init, ingest, next_incremental_hours
from recovery import get_checkpoint, replay_batch, resolve_quarantine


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


def _sample_rows(prefix: str):
    base = datetime(2026, 3, 1, 10, 0, tzinfo=timezone.utc)
    return [
        (f"{prefix}-1", 101, "dev-a", "org/python-api", "PushEvent", base),
        (f"{prefix}-2", 102, "dev-b", "org/rust-core", "PullRequestEvent", base + timedelta(minutes=5)),
        (f"{prefix}-1", 101, "dev-a", "org/python-api", "PushEvent", base),  # intra-batch duplicate
        ("bad-rec", "not-int", "", "badrepo", "PushEvent", "invalid"),      # malformed -> quarantine
    ]


def test_bulk_copy_and_row_insert_equivalence():
    init()
    src_copy = f"test_copy_{uuid.uuid4().hex[:8]}"
    src_row = f"test_row_{uuid.uuid4().hex[:8]}"
    rows = _sample_rows("eq")
    try:
        r_copy = ingest(src_copy, "b1", rows, ingestion_mode="bulk_copy", detailed=True)
        r_row = ingest(src_row, "b1", rows, ingestion_mode="row_insert", detailed=True)

        assert r_copy["received"] == r_row["received"] == 4
        assert r_copy["inserted"] == r_row["inserted"] == 2
        assert r_copy["rejected"] == r_row["rejected"] == 1
        assert r_copy["duplicates"] == r_row["duplicates"] == 1
        assert r_copy["input_sha256"] == r_row["input_sha256"]

        with connect() as c:
            bq_copy = c.execute(
                "SELECT actual_inserted, actual_rejected, actual_duplicates, quality_status FROM batch_quality WHERE id=%s",
                (r_copy["run_id"],),
            ).fetchone()
            bq_row = c.execute(
                "SELECT actual_inserted, actual_rejected, actual_duplicates, quality_status FROM batch_quality WHERE id=%s",
                (r_row["run_id"],),
            ).fetchone()
            assert bq_copy == bq_row == (2, 1, 1, "WARN")
    finally:
        _cleanup_source(src_copy)
        _cleanup_source(src_row)


def test_midstream_failure_rollback_and_replay_recovery():
    init()
    src = f"test_fi_{uuid.uuid4().hex[:8]}"
    base = datetime(2026, 3, 2, 0, 0, tzinfo=timezone.utc)

    def crashing_stream():
        yield ("ok-1", 1, "u1", "org/repo", "PushEvent", base)
        yield ("bad-1", "x", "", "bad", "PushEvent", "bad")
        raise ConnectionResetError("simulated mid-stream socket drop")

    with pytest.raises(RuntimeError, match="ConnectionResetError"):
        ingest(src, "2026-03-02-0", crashing_stream(), chunk_size=1)

    with connect() as c:
        # Zero partial data committed
        assert c.execute("SELECT count(*) FROM events WHERE source=%s", (src,)).fetchone()[0] == 0
        assert c.execute("SELECT count(*) FROM quarantine_records WHERE source=%s", (src,)).fetchone()[0] == 0
        failed_run = c.execute(
            "SELECT id, status, error FROM runs WHERE source=%s AND batch='2026-03-02-0'",
            (src,),
        ).fetchone()
        assert failed_run[1] == "failed"
        assert failed_run[2] == "ConnectionResetError"
        # Manifest and audit recorded even on failure
        assert c.execute("SELECT count(*) FROM ingestion_manifests WHERE run_id=%s", (failed_run[0],)).fetchone()[0] == 1
        assert c.execute("SELECT count(*) FROM audit_log WHERE run_id=%s AND action='ingest_failed'", (failed_run[0],)).fetchone()[0] == 1

    # Recover via controlled replay
    good_rows = [("ok-1", 1, "u1", "org/repo", "PushEvent", base), ("ok-2", 2, "u2", "org/repo", "WatchEvent", base)]
    replayed = replay_batch(src, "2026-03-02-0", lambda: good_rows, actor="test_recovery")
    assert replayed["status"] == "success"
    assert replayed["inserted"] == 2
    assert replayed["replayed_from_run_id"] == failed_run[0]

    # Safe default: replay without supersede refuses
    refused = replay_batch(src, "2026-03-02-0", lambda: good_rows, supersede_existing=False)
    assert refused["status"] == "already_loaded"

    # Controlled supersede replay links ancestry and preserves idempotency
    superseded = replay_batch(src, "2026-03-02-0", lambda: good_rows, supersede_existing=True, actor="test_supersede")
    assert superseded["status"] == "success"
    assert superseded["inserted"] == 0
    assert superseded["duplicates"] == 2
    assert superseded["replayed_from_run_id"] == replayed["run_id"]

    with connect() as c:
        old_status = c.execute("SELECT status FROM runs WHERE id=%s", (replayed["run_id"],)).fetchone()[0]
        assert old_status == "superseded"
        assert c.execute("SELECT count(*) FROM events WHERE source=%s", (src,)).fetchone()[0] == 2


def test_quarantine_resolution_and_checkpoints():
    init()
    src = f"test_q_{uuid.uuid4().hex[:8]}"
    res = ingest(src, "2026-03-05-10", _sample_rows("q"), stream_key="gharchive_hourly", detailed=True)
    assert res["rejected"] == 1

    cp = get_checkpoint(src, "gharchive_hourly")
    assert cp is not None
    assert cp["last_batch"] == "2026-03-05-10"
    assert cp["records_committed"] == 2

    hrs = next_incremental_hours(
        source=src,
        stream_key="gharchive_hourly",
        max_hours=3,
        until_dt=datetime(2026, 3, 5, 16, 0, tzinfo=timezone.utc),
    )
    assert hrs == ["2026-03-05-11", "2026-03-05-12", "2026-03-05-13"]
    assert hours_between("2026-03-05-22", "2026-03-06-1") == [
        "2026-03-05-22",
        "2026-03-05-23",
        "2026-03-06-0",
        "2026-03-06-1",
    ]

    with connect() as c:
        qid = c.execute("SELECT id FROM quarantine_records WHERE source=%s", (src,)).fetchone()[0]
    resolved = resolve_quarantine(qid, resolution="fixed", actor="qa_engineer")
    assert resolved["resolution"] == "fixed"
    assert resolved["resolved_at"] is not None

    dq = build_dq_report(src)
    assert dq["quarantine"]["summary"]["resolved"] == 1
    assert dq["quarantine"]["summary"]["pending"] == 0


def test_freshness_sla_thresholds():
    now = datetime(2026, 6, 10, 12, 0, tzinfo=timezone.utc)
    assert evaluate_freshness("github", now - timedelta(hours=4), now=now)["sla_status"] == "PASS"
    assert evaluate_freshness("github", now - timedelta(hours=36), now=now)["sla_status"] == "WARN"
    assert evaluate_freshness("github", now - timedelta(hours=96), now=now)["sla_status"] == "STALE"
    assert evaluate_freshness("demo", now - timedelta(hours=500), now=now)["sla_status"] == "SYNTHETIC_FIXED"
    assert evaluate_freshness("github", None, now=now)["sla_status"] == "EMPTY"


def test_concurrent_ingestion_advisory_lock_safety():
    import threading
    from pipeline import synthetic_stream

    init()
    src = f"conc_{uuid.uuid4().hex[:8]}"
    barrier = threading.Barrier(4)
    results = []
    errors = []

    def worker():
        try:
            barrier.wait(timeout=10)
            results.append(ingest(src, "race_batch", synthetic_stream(200, seed=77)))
        except Exception as exc:
            errors.append(repr(exc))

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Concurrency errors: {errors}"
    assert sorted(r["status"] for r in results) == [
        "already_loaded",
        "already_loaded",
        "already_loaded",
        "success",
    ]
    with connect() as c:
        bq = c.execute(
            "SELECT quality_status, received, inserted, actual_inserted FROM batch_quality WHERE source=%s",
            (src,),
        ).fetchone()
    assert bq == ("PASS", 200, 200, 200)
