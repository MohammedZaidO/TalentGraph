from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from uuid import uuid4
import pytest
from pipeline import connect, init, ingest
from recovery import replay_batch

def test_key_concurrent_and_restart():
    init()
    source = "idem_" + uuid4().hex
    row = ("one",1,"dev","org/repo","PushEvent",datetime.now(timezone.utc))
    original = ingest(source,"batch",[row],detailed=True)
    def replay():
        return replay_batch(source,"batch",lambda:[row],supersede_existing=True,request_key="same",expected_run_id=original["run_id"])
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(lambda _: replay(), range(3)))
    assert results[0] == results[1] == results[2] == replay()
    with connect() as c:
        assert c.execute("SELECT count(*) FROM runs WHERE source=%s",(source,)).fetchone()[0] == 2
    with pytest.raises(ValueError,match="Stale"):
        replay_batch(source,"batch",lambda:[row],supersede_existing=True,request_key="new",expected_run_id=original["run_id"])

def test_bounded_retry(monkeypatch):
    import recovery
    monkeypatch.setattr(recovery.time,"sleep",lambda _:None)
    calls=[]
    def fail(*args,**kwargs):
        calls.append(1)
        raise RuntimeError("ConnectionResetError")
    monkeypatch.setattr(recovery,"ingest",fail)
    with pytest.raises(RuntimeError):
        replay_batch("x","b",lambda:[],max_attempts=3)
    assert len(calls)==3
    calls.clear()
    def permanent(*args,**kwargs):
        calls.append(1)
        raise RuntimeError("ValueError")
    monkeypatch.setattr(recovery,"ingest",permanent)
    with pytest.raises(RuntimeError):
        replay_batch("x","b",lambda:[])
    assert len(calls)==1
