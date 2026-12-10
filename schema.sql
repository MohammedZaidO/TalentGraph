CREATE TABLE IF NOT EXISTS events (source text NOT NULL, id text NOT NULL, actor_id bigint NOT NULL, login text NOT NULL, repo text NOT NULL, kind text NOT NULL, occurred timestamptz NOT NULL, PRIMARY KEY(source,id));
CREATE INDEX IF NOT EXISTS events_actor ON events(source,actor_id);
CREATE INDEX IF NOT EXISTS events_time ON events(source,occurred);
CREATE TABLE IF NOT EXISTS runs (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, source text NOT NULL, batch text NOT NULL, started timestamptz DEFAULT now(), ended timestamptz, status text NOT NULL, received integer DEFAULT 0, inserted integer DEFAULT 0, rejected integer DEFAULT 0, error text);
CREATE UNIQUE INDEX IF NOT EXISTS runs_batch_success ON runs(source,batch) WHERE status='success';
CREATE OR REPLACE VIEW developers AS SELECT source,actor_id,(array_agg(login ORDER BY occurred DESC,id DESC))[1] AS login,count(*) AS events,count(DISTINCT repo) AS repositories,max(occurred) AS last_seen FROM events GROUP BY source,actor_id;
