from pathlib import Path
from contextlib import asynccontextmanager
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from psycopg.rows import dict_row
from pipeline import connect,init,ingest,demo

@asynccontextmanager
async def lifespan(app):
    init()
    ingest("demo","v2",demo())
    yield

app=FastAPI(title="TalentGraph",version="2.1",lifespan=lifespan)

def query(sql,args=()):
    with connect() as c:
        with c.cursor(row_factory=dict_row) as cur:
            cur.execute(sql,args)
            return cur.fetchall()

@app.get("/api/overview")
def overview(source: str=Query("demo",pattern="^(demo|github)$")):
    return {"metrics":query("SELECT count(*) events,count(DISTINCT actor_id) developers,count(DISTINCT repo) repositories,count(DISTINCT kind) event_types FROM events WHERE source=%s",(source,))[0],
    "activity":query("SELECT occurred::date AS day,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 1",(source,)),
    "types":query("SELECT kind,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 2 DESC",(source,)),
    "repos":query("SELECT repo,count(*) AS total FROM events WHERE source=%s GROUP BY 1 ORDER BY 2 DESC LIMIT 10",(source,)),
    "runs":query("SELECT * FROM runs WHERE source=%s ORDER BY id DESC LIMIT 20",(source,)),
    "quality":query("SELECT count(*) FILTER (WHERE login='') missing_login,count(*) FILTER (WHERE repo='') missing_repo,count(*)-count(DISTINCT id) duplicate_ids,max(occurred) latest_event FROM events WHERE source=%s",(source,))[0]}

@app.get("/api/health")
def health(source: str=Query("demo",pattern="^(demo|github)$")):
    return {"runs":query("SELECT * FROM run_health WHERE source=%s ORDER BY id DESC LIMIT 20",(source,)),
    "rejections":query("SELECT reason,count(*) AS total FROM rejected_records JOIN runs ON runs.id=rejected_records.run_id WHERE source=%s GROUP BY reason ORDER BY total DESC",(source,)),
    "summary":query("SELECT count(*) AS batches,count(*) FILTER (WHERE status='success') AS successful,count(*) FILTER (WHERE status='failed') AS failed,coalesce(sum(received) FILTER (WHERE status='success'),0) AS processed,coalesce(sum(rejected) FILTER (WHERE status='success'),0) AS rejected,coalesce(sum(duplicates),0) AS duplicates FROM run_health WHERE source=%s",(source,))[0]}

@app.get("/api/quality")
def quality(source: str=Query("demo",pattern="^(demo|github)$")):
    return {"batches":query("SELECT * FROM batch_quality WHERE source=%s ORDER BY id DESC LIMIT 20",(source,)),
            "freshness":query("SELECT max(occurred) latest_event, max(occurred) FILTER (WHERE run_id IS NOT NULL) latest_traced_event FROM events WHERE source=%s",(source,))[0]}

@app.get("/api/developers")
def developers(source: str=Query("demo",pattern="^(demo|github)$"),q:str="",limit:int=Query(50,ge=1,le=200),offset:int=Query(0,ge=0)):
    return query("SELECT * FROM developers WHERE source=%s AND login ILIKE %s ORDER BY events DESC,actor_id LIMIT %s OFFSET %s",(source,"%"+q+"%",limit,offset))

@app.get("/",response_class=HTMLResponse)
def dashboard():
    return Path(__file__).with_name("dashboard.html").read_text()
