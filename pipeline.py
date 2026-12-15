import os, gzip, json, random, time
from reliability import validate, retry_get
from datetime import datetime, timezone, timedelta
from pathlib import Path
import requests
import psycopg

def connect():
    return psycopg.connect(os.environ["DATABASE_URL"])

def init():
    with connect() as c:
        c.execute(Path(__file__).with_name("schema.sql").read_text())

def demo():
    rng=random.Random(42)
    base=datetime(2026,1,1,tzinfo=timezone.utc)
    for i in range(10000):
        a=rng.randrange(800)
        yield (str(i),a,f"demo-dev-{a}",f"demo/repo-{rng.randrange(350)}",rng.choice(["PushEvent","PullRequestEvent","IssuesEvent","WatchEvent"]),base+timedelta(hours=rng.randrange(720)))

def archive(hour):
    datetime.strptime(hour,"%Y-%m-%d-%H")
    with retry_get(f"https://data.gharchive.org/{hour}.json.gz") as response:
        response.raise_for_status()
        with gzip.GzipFile(fileobj=response.raw) as stream:
            for line in stream:
                try:
                    e=json.loads(line)
                    yield (str(e["id"]),int(e["actor"]["id"]),e["actor"]["login"],e["repo"]["name"],e["type"],e["created_at"])
                except (ValueError,KeyError,TypeError):
                    yield None

def ingest(source,batch,records):
    with connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",(source+":"+batch,))
        if c.execute("SELECT 1 FROM runs WHERE source=%s AND batch=%s AND status='success'",(source,batch)).fetchone():
            return {"status":"already_loaded"}
        run=c.execute("INSERT INTO runs(source,batch,status) VALUES (%s,%s,'running') RETURNING id",(source,batch)).fetchone()[0]
        received=inserted=rejected=duplicates=0
        try:
            with c.transaction():
                for row in records:
                    received+=1
                    reason=validate(row)
                    if reason:
                        rejected+=1
                        c.execute("INSERT INTO rejected_records(run_id,record_number,reason) VALUES (%s,%s,%s)",(run,received,reason))
                        continue
                    count=c.execute("INSERT INTO events(source,id,actor_id,login,repo,kind,occurred,run_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",(source,*row,run)).rowcount
                    inserted+=count
                    if not count:
                        duplicates+=1
                        c.execute("INSERT INTO duplicate_records VALUES (%s,%s,%s)",(run,received,row[0]))
            status="success"
            error=None
        except Exception as exc:
            status="failed"
            error=type(exc).__name__
            inserted=0
            duplicates=None
        c.execute("UPDATE runs SET ended=now(),status=%s,received=%s,inserted=%s,rejected=%s,duplicate_count=%s,error=%s WHERE id=%s",(status,received,inserted,rejected,duplicates,error,run))
    if status=="failed":
        raise RuntimeError(error)
    return {"status":status,"received":received,"inserted":inserted,"rejected":rejected}

if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser()
    p.add_argument("--hour")
    a=p.parse_args()
    init()
    print(ingest("github",a.hour,archive(a.hour)) if a.hour else ingest("demo","v2",demo()))
