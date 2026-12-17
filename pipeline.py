import argparse
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import time

import psycopg

from contracts import (
    EVENT_CONTRACT_HASH,
    EVENT_CONTRACT_NAME,
    EVENT_CONTRACT_VERSION,
    PIPELINE_VERSION,
    parse_timestamp,
    register_contract,
    sanitize_for_quarantine,
)
from reliability import TokenBucketRateLimiter, retry_get, validate

DEFAULT_CHUNK_SIZE = 10000
ARCHIVE_RATE_LIMITER = TokenBucketRateLimiter(rate_per_sec=2.0, burst=4)


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"])


def init():
    with connect() as c:
        c.execute(Path(__file__).with_name("schema.sql").read_text())
        register_contract(c)


def demo():
    rng = random.Random(42)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for i in range(10000):
        a = rng.randrange(800)
        yield (
            str(i),
            a,
            f"demo-dev-{a}",
            f"demo/repo-{rng.randrange(350)}",
            rng.choice(["PushEvent", "PullRequestEvent", "IssuesEvent", "WatchEvent"]),
            base + timedelta(hours=rng.randrange(720)),
        )


def synthetic_stream(count: int = 10000, seed: int = 42, duplicate_ratio: float = 0.0, malformed_ratio: float = 0.0):
    """Clearly labelled synthetic event generator for benchmarking and stress testing."""
    rng = random.Random(seed)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    kinds = ["PushEvent", "PullRequestEvent", "IssuesEvent", "WatchEvent", "CreateEvent", "IssueCommentEvent"]
    ecosystems = [
        "synth-python/fastapi-svc",
        "synth-data/postgres-etl",
        "synth-ts/react-ui",
        "synth-go/k8s-operator",
        "synth-rust/tokio-worker",
        "synth-ml/pytorch-lab",
    ]
    seen_ids: list[str] = []
    for i in range(count):
        roll = rng.random()
        if malformed_ratio > 0.0 and roll < malformed_ratio:
            yield ("bad-" + str(i), "not-an-int", "", "invalid_repo", "PushEvent", "not-a-ts")
            continue
        if duplicate_ratio > 0.0 and seen_ids and roll < malformed_ratio + duplicate_ratio:
            event_id = rng.choice(seen_ids)
        else:
            event_id = f"synth-{seed}-{i}"
            if len(seen_ids) < 2000:
                seen_ids.append(event_id)
        actor = rng.randrange(max(100, count // 10))
        repo = f"{rng.choice(ecosystems)}-{rng.randrange(80)}"
        yield (
            event_id,
            actor,
            f"synth-dev-{actor}",
            repo,
            rng.choice(kinds),
            base + timedelta(minutes=rng.randrange(43200)),
        )


def parse_hour_str(hour: str) -> datetime:
    dt = datetime.strptime(hour, "%Y-%m-%d-%H")
    return dt.replace(tzinfo=timezone.utc)


def format_hour_str(dt: datetime) -> str:
    dt_utc = dt.astimezone(timezone.utc)
    return f"{dt_utc.year:04d}-{dt_utc.month:02d}-{dt_utc.day:02d}-{dt_utc.hour}"


def hours_between(since_hour: str, until_hour: str) -> list[str]:
    start = parse_hour_str(since_hour)
    end = parse_hour_str(until_hour)
    if end < start:
        raise ValueError("until_hour must be >= since_hour")
    out = []
    cur = start
    while cur <= end:
        out.append(format_hour_str(cur))
        cur += timedelta(hours=1)
    return out


def next_incremental_hours(
    source: str = "github",
    stream_key: str = "gharchive_hourly",
    max_hours: int = 6,
    until_dt: datetime | None = None,
    default_start_hour: str | None = None,
) -> list[str]:
    """Compute the next uningested UTC hours from ingestion_checkpoints."""
    if max_hours < 1:
        return []
    now_utc = (until_dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    # GH Archive publishes hourly files after the hour closes; lag 2h for completeness
    latest_ready = (now_utc - timedelta(hours=2)).replace(minute=0, second=0, microsecond=0)
    with connect() as c:
        row = c.execute(
            "SELECT last_batch, watermark_ts FROM ingestion_checkpoints WHERE source=%s AND stream_key=%s",
            (source, stream_key),
        ).fetchone()
    if row and row[0]:
        try:
            start = parse_hour_str(row[0]) + timedelta(hours=1)
        except ValueError:
            start = latest_ready
    elif default_start_hour:
        start = parse_hour_str(default_start_hour)
    else:
        start = latest_ready
    hours = []
    cur = start
    while cur <= latest_ready and len(hours) < max_hours:
        hours.append(format_hour_str(cur))
        cur += timedelta(hours=1)
    return hours


def archive(hour: str, rate_limiter=ARCHIVE_RATE_LIMITER):
    parse_hour_str(hour)
    url = f"https://data.gharchive.org/{hour}.json.gz"
    with retry_get(url, jitter=0.2, rate_limiter=rate_limiter) as response:
        response.raise_for_status()
        with gzip.GzipFile(fileobj=response.raw) as stream:
            for line in stream:
                try:
                    e = json.loads(line)
                    yield (
                        str(e["id"]),
                        int(e["actor"]["id"]),
                        e["actor"]["login"],
                        e["repo"]["name"],
                        e["type"],
                        e["created_at"],
                    )
                except (ValueError, KeyError, TypeError):
                    yield None


def _log_audit(conn, action: str, source: str, batch: str, run_id: int | None, actor: str, details: dict):
    conn.execute(
        """
        INSERT INTO audit_log(action, source, batch, run_id, actor, details)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        """,
        (action, source, batch, run_id, actor, json.dumps(details, default=str)),
    )


def _record_manifest(
    conn,
    *,
    run_id: int,
    source: str,
    batch: str,
    source_uri: str | None,
    input_sha256: str,
    ingestion_mode: str,
    replayed_from_run_id: int | None,
    parameters: dict,
):
    conn.execute(
        """
        INSERT INTO ingestion_manifests(
            run_id, source, batch, pipeline_version,
            contract_name, contract_version, contract_hash,
            source_uri, input_sha256, ingestion_mode,
            replayed_from_run_id, parameters
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (run_id) DO NOTHING
        """,
        (
            run_id,
            source,
            batch,
            PIPELINE_VERSION,
            EVENT_CONTRACT_NAME,
            EVENT_CONTRACT_VERSION,
            EVENT_CONTRACT_HASH,
            source_uri,
            input_sha256,
            ingestion_mode,
            replayed_from_run_id,
            json.dumps(parameters, default=str),
        ),
    )


def _upsert_checkpoint(
    conn,
    *,
    source: str,
    stream_key: str,
    batch: str,
    run_id: int,
    watermark_ts: datetime | None,
    records_committed: int,
):
    conn.execute(
        """
        INSERT INTO ingestion_checkpoints(
            source, stream_key, last_batch, last_run_id, watermark_ts, records_committed, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (source, stream_key) DO UPDATE SET
            last_batch = EXCLUDED.last_batch,
            last_run_id = EXCLUDED.last_run_id,
            watermark_ts = COALESCE(EXCLUDED.watermark_ts, ingestion_checkpoints.watermark_ts),
            records_committed = ingestion_checkpoints.records_committed + EXCLUDED.records_committed,
            updated_at = now()
        """,
        (source, stream_key, batch, run_id, watermark_ts, records_committed),
    )


def _ingest_bulk_copy(conn, *, source: str, batch: str, run_id: int, records, chunk_size: int):
    conn.execute(
        """
        CREATE TEMP TABLE _stg_events (
            record_number integer NOT NULL,
            id text NOT NULL,
            actor_id bigint NOT NULL,
            login text NOT NULL,
            repo text NOT NULL,
            kind text NOT NULL,
            occurred timestamptz NOT NULL
        ) ON COMMIT DROP
        """
    )
    conn.execute(
        """
        CREATE TEMP TABLE _stg_rejected (
            record_number integer NOT NULL,
            reason text NOT NULL,
            raw_hash text,
            sanitized_payload jsonb
        ) ON COMMIT DROP
        """
    )

    hasher = hashlib.sha256()
    received = 0
    rejected = 0
    max_occurred: datetime | None = None
    valid_buf: list[tuple] = []
    rejected_buf: list[tuple] = []

    def flush_buffers():
        if valid_buf:
            with conn.cursor().copy(
                "COPY _stg_events (record_number, id, actor_id, login, repo, kind, occurred) FROM STDIN"
            ) as copy:
                for item in valid_buf:
                    copy.write_row(item)
            valid_buf.clear()
        if rejected_buf:
            with conn.cursor().copy(
                "COPY _stg_rejected (record_number, reason, raw_hash, sanitized_payload) FROM STDIN"
            ) as copy:
                for item in rejected_buf:
                    copy.write_row(item)
            rejected_buf.clear()

    for row in records:
        received += 1
        hasher.update(repr(row).encode("utf-8", errors="replace"))
        hasher.update(b"\n")
        reason = validate(row)
        if reason:
            rejected += 1
            raw_hash, sanitized = sanitize_for_quarantine(row)
            rejected_buf.append((received, reason, raw_hash, json.dumps(sanitized)))
        else:
            dt_utc, _ = parse_timestamp(row[5])
            if dt_utc is not None and (max_occurred is None or dt_utc > max_occurred):
                max_occurred = dt_utc
            valid_buf.append((received, row[0], row[1], row[2], row[3], row[4], dt_utc))
        if len(valid_buf) + len(rejected_buf) >= chunk_size:
            flush_buffers()

    flush_buffers()

    counts = conn.execute(
        """
        WITH ranked AS (
            SELECT
                record_number, id, actor_id, login, repo, kind, occurred,
                row_number() OVER (PARTITION BY id ORDER BY record_number) AS rn
            FROM _stg_events
        ),
        inserted_rows AS (
            INSERT INTO events(source, id, actor_id, login, repo, kind, occurred, run_id)
            SELECT %s, id, actor_id, login, repo, kind, occurred, %s
            FROM ranked
            WHERE rn = 1
            ON CONFLICT (source, id) DO NOTHING
            RETURNING id
        ),
        dup_rows AS (
            INSERT INTO duplicate_records(run_id, record_number, event_id)
            SELECT %s, r.record_number, r.id
            FROM ranked r
            LEFT JOIN inserted_rows ins ON ins.id = r.id AND r.rn = 1
            WHERE ins.id IS NULL
            RETURNING record_number
        )
        SELECT
            (SELECT count(*) FROM inserted_rows) AS ins_count,
            (SELECT count(*) FROM dup_rows) AS dup_count
        """,
        (source, run_id, run_id),
    ).fetchone()
    inserted, duplicates = int(counts[0]), int(counts[1])

    if rejected > 0:
        conn.execute(
            """
            INSERT INTO rejected_records(run_id, record_number, reason)
            SELECT %s, record_number, reason FROM _stg_rejected
            """,
            (run_id,),
        )
        conn.execute(
            """
            INSERT INTO quarantine_records(
                run_id, source, batch, record_number, reason,
                contract_version, raw_hash, sanitized_payload
            )
            SELECT %s, %s, %s, record_number, reason, %s, raw_hash, sanitized_payload
            FROM _stg_rejected
            """,
            (run_id, source, batch, EVENT_CONTRACT_VERSION),
        )

    return received, inserted, rejected, duplicates, hasher.hexdigest(), max_occurred


def _ingest_row_by_row(conn, *, source: str, batch: str, run_id: int, records):
    """Legacy 2.1-compatible row-by-row insertion path (retained for baseline benchmarking)."""
    hasher = hashlib.sha256()
    received = inserted = rejected = duplicates = 0
    max_occurred: datetime | None = None
    for row in records:
        received += 1
        hasher.update(repr(row).encode("utf-8", errors="replace"))
        hasher.update(b"\n")
        reason = validate(row)
        if reason:
            rejected += 1
            raw_hash, sanitized = sanitize_for_quarantine(row)
            conn.execute(
                "INSERT INTO rejected_records(run_id, record_number, reason) VALUES (%s, %s, %s)",
                (run_id, received, reason),
            )
            conn.execute(
                """
                INSERT INTO quarantine_records(
                    run_id, source, batch, record_number, reason,
                    contract_version, raw_hash, sanitized_payload
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (run_id, source, batch, received, reason, EVENT_CONTRACT_VERSION, raw_hash, json.dumps(sanitized)),
            )
            continue
        dt_utc, _ = parse_timestamp(row[5])
        if dt_utc is not None and (max_occurred is None or dt_utc > max_occurred):
            max_occurred = dt_utc
        count = conn.execute(
            "INSERT INTO events(source, id, actor_id, login, repo, kind, occurred, run_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (source, row[0], row[1], row[2], row[3], row[4], dt_utc, run_id),
        ).rowcount
        inserted += count
        if not count:
            duplicates += 1
            conn.execute("INSERT INTO duplicate_records VALUES (%s, %s, %s)", (run_id, received, row[0]))
    return received, inserted, rejected, duplicates, hasher.hexdigest(), max_occurred


def ingest(
    source,
    batch,
    records,
    *,
    ingestion_mode: str = "bulk_copy",
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    source_uri: str | None = None,
    stream_key: str | None = None,
    replayed_from_run_id: int | None = None,
    actor: str = "system",
    parameters: dict | None = None,
    detailed: bool = False,
    replay_factory=None,
    supersede_existing: bool = False,
    request_key: str | None = None,
    expected_run_id: int | None = None,
):
    t0 = time.perf_counter()
    resolved_stream = stream_key or ("gharchive_hourly" if source == "github" else f"{source}_default")
    resolved_uri = source_uri or (f"https://data.gharchive.org/{batch}.json.gz" if source == "github" else f"synthetic://{source}/{batch}")
    params = dict(parameters or {})
    params.setdefault("chunk_size", chunk_size)

    with connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (source + ":" + batch,))
        existing = c.execute("SELECT id FROM runs WHERE source=%s AND batch=%s AND status='success'", (source, batch)).fetchone()
        fingerprint = json.dumps([supersede_existing, expected_run_id, source_uri, chunk_size])
        if request_key is not None:
            cached = c.execute("SELECT fingerprint,result FROM recovery_requests WHERE source=%s AND batch=%s AND request_key=%s", (source,batch,request_key)).fetchone()
            if cached:
                if cached[0] != fingerprint:
                    raise ValueError("Idempotency key reused with different parameters")
                return cached[1]
        if expected_run_id is not None and (not existing or existing[0] != expected_run_id):
            raise ValueError("Stale recovery request")
        if existing and (replay_factory is None or not supersede_existing):
            return {"status": "already_loaded"}
        if replay_factory is not None:
            prior = existing or c.execute("SELECT id FROM runs WHERE source=%s AND batch=%s AND status='failed' ORDER BY id DESC LIMIT 1", (source, batch)).fetchone()
            replayed_from_run_id = prior[0] if prior else None
            params["replayed_from_run_id"] = replayed_from_run_id
        register_contract(c)
        run = c.execute(
            "INSERT INTO runs(source, batch, status, started) VALUES (%s, %s, 'running', clock_timestamp()) RETURNING id",
            (source, batch),
        ).fetchone()[0]
        _log_audit(c, "ingest_started", source, batch, run, actor, {"ingestion_mode": ingestion_mode, "source_uri": resolved_uri})

        received = inserted = rejected = 0
        duplicates: int | None = 0
        input_sha256 = ""
        max_occurred: datetime | None = None
        try:
            with c.transaction():
                if replay_factory is not None:
                    records = replay_factory()
                if ingestion_mode == "row_insert":
                    received, inserted, rejected, duplicates, input_sha256, max_occurred = _ingest_row_by_row(
                        c, source=source, batch=batch, run_id=run, records=records
                    )
                else:
                    received, inserted, rejected, duplicates, input_sha256, max_occurred = _ingest_bulk_copy(
                        c, source=source, batch=batch, run_id=run, records=records, chunk_size=chunk_size
                    )
                if replay_factory is not None:
                    evidence = c.execute("SELECT (SELECT count(*) FROM events WHERE run_id=%s), (SELECT count(*) FROM rejected_records WHERE run_id=%s), (SELECT count(*) FROM duplicate_records WHERE run_id=%s)", (run, run, run)).fetchone()
                    if received == 0 or received != inserted + rejected + duplicates or tuple(evidence) != (inserted, rejected, duplicates):
                        raise ValueError("Replay quality gate failed")
                    if existing:
                        c.execute("UPDATE runs SET status='superseded' WHERE id=%s", (existing[0],))
                        _log_audit(c, "batch_superseded", source, batch, existing[0], actor, {"replacement_run_id": run})
                    _log_audit(c, "batch_replayed", source, batch, run, actor, {"replayed_from_run_id": replayed_from_run_id})
            status = "success"
            error = None
            error_detail = None
        except Exception as exc:
            status = "failed"
            error = type(exc).__name__
            error_detail = str(exc)[:300]
            inserted = 0
            duplicates = None

        c.execute(
            "UPDATE runs SET ended=clock_timestamp(), status=%s, received=%s, inserted=%s, rejected=%s, duplicate_count=%s, error=%s WHERE id=%s",
            (status, received, inserted, rejected, duplicates, error, run),
        )
        _record_manifest(
            c,
            run_id=run,
            source=source,
            batch=batch,
            source_uri=resolved_uri,
            input_sha256=input_sha256,
            ingestion_mode=ingestion_mode,
            replayed_from_run_id=replayed_from_run_id,
            parameters=params,
        )
        if status == "success":
            _upsert_checkpoint(
                c,
                source=source,
                stream_key=resolved_stream,
                batch=batch,
                run_id=run,
                watermark_ts=max_occurred,
                records_committed=inserted,
            )
            _log_audit(
                c,
                "ingest_succeeded",
                source,
                batch,
                run,
                actor,
                {
                    "received": received,
                    "inserted": inserted,
                    "rejected": rejected,
                    "duplicates": duplicates,
                    "input_sha256": input_sha256,
                },
            )
        else:
            _log_audit(
                c,
                "ingest_failed",
                source,
                batch,
                run,
                actor,
                {"error": error, "detail": error_detail, "received_before_failure": received},
            )

        if status == "success" and request_key is not None:
            result = {"run_id":run,"status":status,"source":source,"batch":batch,"received":received,"inserted":inserted,"rejected":rejected,"duplicates":duplicates,"input_sha256":input_sha256,"ingestion_mode":ingestion_mode,"replayed_from_run_id":replayed_from_run_id,"duration_seconds":round(time.perf_counter()-t0,4)}
            c.execute("INSERT INTO recovery_requests(source,batch,request_key,fingerprint,result) VALUES (%s,%s,%s,%s,%s::jsonb)", (source,batch,request_key,fingerprint,json.dumps(result)))

    if status == "failed":
        raise RuntimeError(error)

    if detailed:
        return {
            "run_id": run,
            "status": status,
            "source": source,
            "batch": batch,
            "received": received,
            "inserted": inserted,
            "rejected": rejected,
            "duplicates": duplicates,
            "input_sha256": input_sha256,
            "ingestion_mode": ingestion_mode,
            "replayed_from_run_id": replayed_from_run_id,
            "duration_seconds": round(time.perf_counter() - t0, 4),
        }
    return {"status": status, "received": received, "inserted": inserted, "rejected": rejected}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="TalentGraph 2.2 Ingestion CLI")
    p.add_argument("--hour", help="Single GH Archive UTC hour (YYYY-MM-DD-H)")
    p.add_argument("--since", help="Start UTC hour for range ingestion (YYYY-MM-DD-H)")
    p.add_argument("--until", help="End UTC hour for range ingestion (YYYY-MM-DD-H)")
    p.add_argument("--incremental", action="store_true", help="Ingest next uningested UTC hours from checkpoint")
    p.add_argument("--max-hours", type=int, default=4, help="Max hours for incremental mode")
    p.add_argument("--replay", action="store_true", help="Replay a failed or superseded batch")
    p.add_argument("--supersede", action="store_true", help="Allow superseding an already-successful batch during replay")
    p.add_argument("--mode", choices=["bulk_copy", "row_insert"], default="bulk_copy")
    p.add_argument("--dq-report", choices=["demo", "github"], help="Print data quality report for source")
    a = p.parse_args()

    init()

    if a.dq_report:
        from dq_report import build_dq_report, render_markdown_report
        print(render_markdown_report(build_dq_report(a.dq_report)))
    elif a.replay:
        from recovery import replay_batch
        if a.hour:
            print(json.dumps(replay_batch("github", a.hour, lambda: archive(a.hour), supersede_existing=a.supersede), default=str))
        else:
            print(json.dumps(replay_batch("demo", "v2", demo, supersede_existing=a.supersede), default=str))
    elif a.incremental:
        hrs = next_incremental_hours(max_hours=a.max_hours)
        results = [ingest("github", h, archive(h), ingestion_mode=a.mode, detailed=True) for h in hrs]
        print(json.dumps({"hours": hrs, "results": results}, default=str))
    elif a.since and a.until:
        hrs = hours_between(a.since, a.until)
        results = [ingest("github", h, archive(h), ingestion_mode=a.mode, detailed=True) for h in hrs]
        print(json.dumps({"hours": hrs, "results": results}, default=str))
    elif a.hour:
        print(ingest("github", a.hour, archive(a.hour), ingestion_mode=a.mode))
    else:
        print(ingest("demo", "v2", demo(), ingestion_mode=a.mode))
