# TalentGraph 2.2 — Proposed Release Plan

> **Current status:** Implemented and verified locally on branch `feature/talentgraph-2.2` (branched from `origin/feature/data-quality-assurance` @ `3d5accd`). No commits have been pushed, merged, published, or deployed.

---

## 1. Release Scope & Compatibility

- **Additive database migration:** All new tables (`schema_contracts`, `quarantine_records`, `ingestion_manifests`, `ingestion_checkpoints`, `audit_log`, `orchestration_runs`), indexes, and views (`batch_lineage`, `technology_trends`) use `IF NOT EXISTS` / `CREATE OR REPLACE VIEW`. Existing 2.1 / `feature/data-quality-assurance` databases migrate cleanly on startup via `init()`.
- **Backward-compatible API & Python contracts:**
  - Existing endpoints (`/api/overview`, `/api/health`, `/api/quality`, `/api/developers`, `/`) preserve all existing response fields.
  - `pipeline.ingest()` preserves its exact default return dictionary (`{"status", "received", "inserted", "rejected"}` or `{"status": "already_loaded"}`); extended lineage metadata is opt-in via `detailed=True`.
  - All existing tests (`test_demo.py`, `test_reliability.py`, `tests/integration.py`) pass without modification.

---

## 2. Pre-Merge Verification Checklist

- [x] `docker compose up -d --build` builds cleanly and passes `db` + `app` healthchecks.
- [x] `python -m unittest discover -s tests -p test_reliability.py` — 3/3 passed.
- [x] `python -m tests.integration` — reliability, lineage, and reconciliation checks passed.
- [x] `pytest -v tests/` — 22/22 passed (contracts, rate limits, bulk COPY vs row-insert equivalence, mid-stream failure rollback, replay recovery, quarantine resolution, checkpoints, FastAPI endpoints, Prefect flows).
- [x] Reproducible synthetic & public GH Archive benchmarks executed and saved in `benchmarks/RESULTS.md` and `benchmarks/results.json`.
- [x] Live dashboard verified across all 4 tabs with both `demo` (10,000 events) and `github` (137,016 real GH Archive events from `2026-01-01-0`).
- [ ] User review of local git diff (`git diff origin/main..HEAD`).
- [ ] Explicit user approval to push branch and open Pull Request.

---

## 3. Rollout Sequence (After User Approval)

1. **Review & Push:** Push `feature/talentgraph-2.2` to `origin` and open a PR targeting `main` (superseding or incorporating `feature/data-quality-assurance`).
2. **CI Verification:** Confirm GitHub Actions workflow (`.github/workflows/ci.yml`) passes all container startup, idempotency, unit, integration, API, and `/metrics` checks on `ubuntu-latest`.
3. **Merge & Tag:** Squash-merge or merge-commit into `main`, then create annotated release tag `v2.2.0` with release notes linking `benchmarks/RESULTS.md` and `docs/INTERVIEW_STUDY_GUIDE.md`.
4. **Post-Release Verification (Optional):** Run `docker compose --profile orchestration run --rm orchestrator` to verify scheduled Prefect health audit execution in target environment.

---

## 4. Rollback Plan

- Because all schema changes are strictly additive (no destructive `DROP` or `ALTER COLUMN TYPE`), rolling back application code to `v2.1` or `3d5accd` is safe without rolling back the PostgreSQL database.
- If a clean schema reset is desired in a local/staging environment, run `docker compose down -v` and redeploy the prior tag.
