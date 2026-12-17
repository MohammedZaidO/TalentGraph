from datetime import datetime, timezone
from uuid import uuid4
import pytest
from pipeline import connect, init, ingest
from recovery import replay_batch

def test_failed_replacement_preserves_success():
    init()
    source = "atomic_" + uuid4().hex
    row = ("one", 1, "dev", "org/repo", "PushEvent", datetime.now(timezone.utc))
    original = ingest(source, "batch", [row], detailed=True)
    def broken():
        yield ("two", *row[1:])
        raise ConnectionResetError("injected")
    with pytest.raises(RuntimeError, match="ConnectionResetError"):
        replay_batch(source, "batch", broken, supersede_existing=True, max_attempts=1)
    with connect() as c:
        assert c.execute("SELECT status FROM runs WHERE id=%s", (original["run_id"],)).fetchone()[0] == "success"
        assert c.execute("SELECT count(*) FROM events WHERE source=%s", (source,)).fetchone()[0] == 1
        assert c.execute("SELECT count(*) FROM runs WHERE source=%s AND status='failed'", (source,)).fetchone()[0] == 1
    result = replay_batch(source, "batch", lambda: [row], supersede_existing=True)
    assert result["duplicates"] == 1
    with connect() as c:
        assert c.execute("SELECT status FROM runs WHERE id=%s", (original["run_id"],)).fetchone()[0] == "superseded"
        assert c.execute("SELECT run_id FROM events WHERE source=%s", (source,)).fetchone()[0] == original["run_id"]
