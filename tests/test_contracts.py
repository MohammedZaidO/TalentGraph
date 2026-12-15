from datetime import datetime, timezone

from contracts import (
    EVENT_CONTRACT_HASH,
    EVENT_CONTRACT_NAME,
    EVENT_CONTRACT_VERSION,
    contract_hash,
    sanitize_for_quarantine,
    validate_event_record,
)


def test_contract_hash_deterministic():
    assert len(EVENT_CONTRACT_HASH) == 64
    assert EVENT_CONTRACT_HASH == contract_hash()
    assert EVENT_CONTRACT_NAME == "talentgraph.activity_event"
    assert EVENT_CONTRACT_VERSION == "2.2"


def test_valid_record_passes():
    row = ("evt-1", 42, "alice", "org/project-1", "PushEvent", "2026-01-15T12:30:00Z")
    assert validate_event_record(row) is None


def test_invalid_shapes_and_types():
    assert validate_event_record(None) == "invalid_shape"
    assert validate_event_record(("only", "two")) == "invalid_shape"
    assert validate_event_record(("1", "42", "alice", "org/repo", "PushEvent", "2026-01-01T00:00:00Z")) == "invalid_actor"
    assert validate_event_record(("1", True, "alice", "org/repo", "PushEvent", "2026-01-01T00:00:00Z")) == "invalid_actor"
    assert validate_event_record(("1", 2**63, "alice", "org/repo", "PushEvent", "2026-01-01T00:00:00Z")) == "invalid_actor"


def test_text_length_and_repo_format():
    ts = "2026-01-01T00:00:00Z"
    assert validate_event_record(("1", 1, "  ", "org/repo", "PushEvent", ts)) == "missing_text"
    assert validate_event_record(("1", 1, "alice", "no-slash-repo", "PushEvent", ts)) == "invalid_repo_format"
    assert validate_event_record(("x" * 129, 1, "alice", "org/repo", "PushEvent", ts)) == "field_too_long"


def test_timestamp_rules():
    assert validate_event_record(("1", 1, "alice", "org/repo", "PushEvent", "2026-01-01T00:00:00")) == "missing_timezone"
    assert validate_event_record(("1", 1, "alice", "org/repo", "PushEvent", "not-a-date")) == "invalid_timestamp"
    assert validate_event_record(("1", 1, "alice", "org/repo", "PushEvent", "1999-01-01T00:00:00Z")) == "timestamp_out_of_bounds"
    assert validate_event_record(("1", 1, "alice", "org/repo", "PushEvent", datetime(2026, 2, 1, tzinfo=timezone.utc))) is None


def test_quarantine_sanitization_truncates_and_hashes():
    long_str = "A" * 200
    raw_hash, payload = sanitize_for_quarantine(("id-1", "bad-int", long_str, "badrepo", "PushEvent", "badts"))
    assert len(raw_hash) == 64
    assert payload["length"] == 6
    assert payload["fields"]["login"]["preview"].endswith("...[truncated]")
    assert len(payload["fields"]["login"]["preview"]) < 90
