import json
from datetime import datetime, timezone

from pipeline import _log_audit, connect, ingest


def replay_batch(
    source: str,
    batch: str,
    records_factory,
    *,
    supersede_existing: bool = False,
    actor: str = "operator",
    source_uri: str | None = None,
    chunk_size: int = 10000,
) -> dict:
    """
    Controlled, auditable batch replay.

    - If a prior successful run exists and supersede_existing=False, refuses safely.
    - If supersede_existing=True, transitions the prior successful run to 'superseded'
      only after replacement evidence is validated, in the same transaction and under
      the same advisory lock as ingestion. Failed attempts preserve the original.
    - If the latest run for (source, batch) failed, replays directly linked to that failed run.
    """
    return ingest(
        source, batch, None,
        ingestion_mode="replay",
        chunk_size=chunk_size,
        source_uri=source_uri,
        actor=actor,
        parameters={"supersede_existing": supersede_existing},
        detailed=True,
        replay_factory=records_factory,
        supersede_existing=supersede_existing,
    )


def resolve_quarantine(quarantine_id: int, resolution: str = "ignored", actor: str = "operator") -> dict | None:
    if resolution not in ("ignored", "replayed", "fixed", "pending"):
        raise ValueError(f"Unsupported resolution: {resolution}")
    with connect() as c:
        row = c.execute(
            """
            UPDATE quarantine_records
            SET resolution = %s,
                resolved_at = CASE WHEN %s = 'pending' THEN NULL ELSE now() END
            WHERE id = %s
            RETURNING id, run_id, source, batch, record_number, reason, resolution, resolved_at
            """,
            (resolution, resolution, quarantine_id),
        ).fetchone()
        if not row:
            return None
        _log_audit(
            c,
            "quarantine_resolved",
            row[2],
            row[3],
            row[1],
            actor,
            {"quarantine_id": row[0], "record_number": row[4], "resolution": resolution},
        )
        return {
            "id": row[0],
            "run_id": row[1],
            "source": row[2],
            "batch": row[3],
            "record_number": row[4],
            "reason": row[5],
            "resolution": row[6],
            "resolved_at": row[7].isoformat() if row[7] else None,
        }


def get_checkpoint(source: str, stream_key: str) -> dict | None:
    with connect() as c:
        row = c.execute(
            """
            SELECT source, stream_key, last_batch, last_run_id, watermark_ts, records_committed, updated_at
            FROM ingestion_checkpoints
            WHERE source = %s AND stream_key = %s
            """,
            (source, stream_key),
        ).fetchone()
    if not row:
        return None
    return {
        "source": row[0],
        "stream_key": row[1],
        "last_batch": row[2],
        "last_run_id": row[3],
        "watermark_ts": row[4].isoformat() if row[4] else None,
        "records_committed": row[5],
        "updated_at": row[6].isoformat() if row[6] else None,
    }


def reset_checkpoint(source: str, stream_key: str, last_batch: str, actor: str = "operator") -> dict:
    with connect() as c:
        c.execute(
            """
            INSERT INTO ingestion_checkpoints(source, stream_key, last_batch, updated_at)
            VALUES (%s, %s, %s, now())
            ON CONFLICT (source, stream_key) DO UPDATE SET
                last_batch = EXCLUDED.last_batch,
                updated_at = now()
            """,
            (source, stream_key, last_batch),
        )
        _log_audit(
            c,
            "checkpoint_reset",
            source,
            last_batch,
            None,
            actor,
            {"stream_key": stream_key, "reset_to": last_batch, "at": datetime.now(timezone.utc).isoformat()},
        )
    return get_checkpoint(source, stream_key)
