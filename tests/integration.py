from pipeline import ingest,connect
from datetime import datetime,timezone
row=("test-1",1,"test","test/repo","PushEvent",datetime.now(timezone.utc))
assert ingest("test","one",[row,row,None])=={"status":"success","received":3,"inserted":1,"rejected":1}
assert ingest("test","one",[row])["status"]=="already_loaded"
def broken():
    yield ("test-2",*row[1:])
    raise RuntimeError("simulated failure")
try:
    ingest("test","failure",broken())
except RuntimeError:
    pass
else:
    raise AssertionError("expected failure")
with connect() as c:
    assert c.execute("SELECT count(*) FROM events WHERE source='test'").fetchone()[0]==1
    assert c.execute("SELECT count(*) FROM rejected_records JOIN runs ON runs.id=run_id WHERE source='test'").fetchone()[0]==1
    assert c.execute("SELECT status FROM runs WHERE source='test' AND batch='failure'").fetchone()[0]=="failed"
print("Database reliability checks passed")

with connect() as c:
    q=c.execute("SELECT actual_inserted,actual_rejected,actual_duplicates,quality_status FROM batch_quality WHERE source='test' AND batch='one'").fetchone()
    assert q==(1,1,1,'WARN'),q
    original=c.execute("SELECT run_id FROM events WHERE source='test' AND id='test-1'").fetchone()[0]
assert ingest("test","two",[row])["inserted"]==0
with connect() as c:
    assert c.execute("SELECT run_id FROM events WHERE source='test' AND id='test-1'").fetchone()[0]==original
    assert c.execute("SELECT quality_status FROM batch_quality WHERE source='test' AND batch='two'").fetchone()[0]=='PASS'
    c.execute("UPDATE runs SET duplicate_count=99 WHERE source='test' AND batch='two'")
    assert c.execute("SELECT quality_status FROM batch_quality WHERE source='test' AND batch='two'").fetchone()[0]=='FAIL'
    c.execute("UPDATE runs SET duplicate_count=1 WHERE source='test' AND batch='two'")
print("Lineage and reconciliation checks passed")
