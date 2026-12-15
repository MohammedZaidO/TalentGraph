import hashlib
import json
import re
from datetime import datetime, timezone

PIPELINE_VERSION = "2.2.0"
EVENT_CONTRACT_NAME = "talentgraph.activity_event"
EVENT_CONTRACT_VERSION = "2.2"

REPO_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
MAX_TEXT_LEN = {
    "id": 128,
    "login": 128,
    "repo": 256,
    "kind": 64,
}
MIN_EVENT_YEAR = 2008
MAX_EVENT_YEAR = 2035

KNOWN_GITHUB_EVENT_TYPES = frozenset({
    "CommitCommentEvent",
    "CreateEvent",
    "DeleteEvent",
    "ForkEvent",
    "GollumEvent",
    "IssueCommentEvent",
    "IssuesEvent",
    "MemberEvent",
    "PublicEvent",
    "PullRequestEvent",
    "PullRequestReviewCommentEvent",
    "PullRequestReviewEvent",
    "PullRequestReviewThreadEvent",
    "PushEvent",
    "ReleaseEvent",
    "SponsorshipEvent",
    "WatchEvent",
})

EVENT_CONTRACT_DEFINITION = {
    "name": EVENT_CONTRACT_NAME,
    "version": EVENT_CONTRACT_VERSION,
    "fields": {
        "id": {"type": "string", "required": True, "max_length": MAX_TEXT_LEN["id"]},
        "actor_id": {"type": "int64", "required": True, "min": -(2**63), "max": 2**63 - 1},
        "login": {"type": "string", "required": True, "max_length": MAX_TEXT_LEN["login"]},
        "repo": {
            "type": "string",
            "required": True,
            "max_length": MAX_TEXT_LEN["repo"],
            "pattern": REPO_PATTERN.pattern,
        },
        "kind": {"type": "string", "required": True, "max_length": MAX_TEXT_LEN["kind"]},
        "occurred": {
            "type": "timestamptz",
            "required": True,
            "timezone_required": True,
            "min_year": MIN_EVENT_YEAR,
            "max_year": MAX_EVENT_YEAR,
        },
    },
    "primary_key": ["source", "id"],
    "privacy_policy": "raw payloads are not stored in events; quarantine stores SHA-256 digest and bounded sanitized metadata only",
}


def contract_hash() -> str:
    canonical = json.dumps(EVENT_CONTRACT_DEFINITION, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


EVENT_CONTRACT_HASH = contract_hash()


def parse_timestamp(value) -> tuple[datetime | None, str | None]:
    try:
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str):
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        else:
            return None, "invalid_timestamp"
        if dt.tzinfo is None:
            return None, "missing_timezone"
        dt_utc = dt.astimezone(timezone.utc)
        if dt_utc.year < MIN_EVENT_YEAR or dt_utc.year > MAX_EVENT_YEAR:
            return None, "timestamp_out_of_bounds"
        return dt_utc, None
    except (ValueError, TypeError, AttributeError):
        return None, "invalid_timestamp"


def validate_event_record(row) -> str | None:
    if not isinstance(row, (tuple, list)) or len(row) != 6:
        return "invalid_shape"
    event_id, actor_id, login, repo, kind, occurred = row
    if not all(isinstance(v, str) and v.strip() for v in (event_id, login, repo, kind)):
        return "missing_text"
    if type(actor_id) is not int or not (-(2**63) <= actor_id < 2**63):
        return "invalid_actor"
    if (
        len(event_id) > MAX_TEXT_LEN["id"]
        or len(login) > MAX_TEXT_LEN["login"]
        or len(repo) > MAX_TEXT_LEN["repo"]
        or len(kind) > MAX_TEXT_LEN["kind"]
    ):
        return "field_too_long"
    if not REPO_PATTERN.match(repo.strip()):
        return "invalid_repo_format"
    _, ts_err = parse_timestamp(occurred)
    if ts_err:
        return ts_err
    return None


def _truncate(val, max_len: int = 64):
    if val is None or isinstance(val, (bool, int, float)):
        return val
    if isinstance(val, datetime):
        return val.isoformat()
    text = str(val)
    return text if len(text) <= max_len else text[:max_len] + "...[truncated]"


def sanitize_for_quarantine(row) -> tuple[str, dict]:
    raw_repr = repr(row).encode("utf-8", errors="replace")
    raw_hash = hashlib.sha256(raw_repr).hexdigest()
    if not isinstance(row, (tuple, list)):
        payload = {"row_type": type(row).__name__, "preview": _truncate(row, 48)}
    else:
        field_names = ("id", "actor_id", "login", "repo", "kind", "occurred")
        fields = {}
        for idx, val in enumerate(row[:8]):
            name = field_names[idx] if idx < len(field_names) else f"extra_{idx}"
            fields[name] = {
                "type": type(val).__name__,
                "preview": _truncate(val, 64),
            }
        payload = {"length": len(row), "fields": fields}
    return raw_hash, payload


def register_contract(conn) -> None:
    conn.execute(
        """
        INSERT INTO schema_contracts(contract_name, version, schema_hash, definition)
        VALUES (%s, %s, %s, %s::jsonb)
        ON CONFLICT (contract_name, version) DO NOTHING
        """,
        (
            EVENT_CONTRACT_NAME,
            EVENT_CONTRACT_VERSION,
            EVENT_CONTRACT_HASH,
            json.dumps(EVENT_CONTRACT_DEFINITION),
        ),
    )
