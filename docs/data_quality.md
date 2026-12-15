# Data Quality, Schema Contracts & Quarantine (TalentGraph 2.2)

## 1. Versioned Schema Contracts (`contracts.py` + `schema_contracts`)

Every ingested record is validated against a formally versioned schema contract (`talentgraph.activity_event@2.2`) whose canonical JSON definition is fingerprinted with SHA-256 and registered idempotently in `schema_contracts`.

| Field | Type | Constraints | Rejection Reason |
|---|---|---|---|
| Tuple shape | 6-tuple | Length must equal 6 | `invalid_shape` |
| `id` | `text` | Non-empty string, max 128 chars | `missing_text` / `field_too_long` |
| `actor_id` | `int64` | Strict Python `int` (not `bool`), `[-2^63, 2^63-1]` | `invalid_actor` |
| `login` | `text` | Non-empty string, max 128 chars | `missing_text` / `field_too_long` |
| `repo` | `text` | Non-empty, max 256 chars, `owner/name` regex | `missing_text` / `invalid_repo_format` / `field_too_long` |
| `kind` | `text` | Non-empty string, max 64 chars | `missing_text` / `field_too_long` |
| `occurred` | `timestamptz` | Timezone-aware ISO-8601 or `datetime`, year in `[2008, 2035]` | `invalid_timestamp` / `missing_timezone` / `timestamp_out_of_bounds` |

## 2. Rejected-Record Quarantine (`quarantine_records`)

- Invalid records are logged in both `rejected_records` (for strict reconciliation with `batch_quality`) and `quarantine_records` (for operator triage and auditability).
- **Privacy & storage discipline**: raw payloads are never stored verbatim in `events` or `quarantine_records`. Quarantine stores only a SHA-256 `raw_hash` and a bounded `sanitized_payload` JSONB snapshot (field types and values truncated to 64 chars).
- Operators can inspect and resolve quarantined records via `GET /api/quarantine` and `POST /api/quarantine/{id}/resolve` (`ignored`, `fixed`, `replayed`, `pending`), with every action recorded in `audit_log`.

## 3. Independent Reconciliation (`batch_quality`)

Every committed event retains its originating `run_id` (legacy pre-2.1.1 rows retain `NULL`). Duplicate outcomes are independently recorded in `duplicate_records`. Failed transactions roll back all staged writes atomically.

The `batch_quality` view reconciles `runs` counters against actual committed rows in `events`, `rejected_records`, and `duplicate_records`:

- **PASS**: `status = 'success'`, `received > 0`, `rejected = 0`, and all counters exactly match committed evidence (`received == inserted + rejected + duplicate_count` and `actual_* == recorded`).
- **WARN**: legacy runs (`duplicate_count IS NULL`), `superseded` runs, empty batches, or successful batches with `rejected > 0` whose counters still reconcile exactly.
- **FAIL**: failed runs or any counter/evidence mismatch (tamper or reconciliation failure).

## 4. Freshness SLA Thresholds (`dq_report.py`)

Evaluated per source against `max(events.occurred)`:

- `github`: `PASS` ($\le 24\text{h}$ lag), `WARN` ($\le 72\text{h}$ lag), `STALE` ($> 72\text{h}$ lag), `EMPTY` (no events).
- `demo`: `SYNTHETIC_FIXED` (deterministic 30-day synthetic window anchored at `2026-01-01T00:00:00Z`).

Generate a Markdown DQ report from CLI at any time:

```sh
docker compose exec -T app python pipeline.py --dq-report github
```
