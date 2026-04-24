# How the pipeline is built

This is the companion to [`REQUIREMENTS.md`](REQUIREMENTS.md). The requirements
doc is about *what* we promised to deliver; this one is about *how* we actually
delivered it, what each DAG does, and why we picked the stack we did instead of
the other options we saw in the course.

## The shape of the thing

```mermaid
flowchart LR
    FH_WS[Finnhub WebSocket] --> TS[trade-streamer pod<br/>stream_trades.py]
    FH_REST[Finnhub company-news REST] --> AF[Airflow scheduler]
    TS -- 1 doc per symbol per sec --> MONGO[(MongoDB replica set<br/>trading_data.trades)]
    MONGO -- every 2 min --> AF
    AF -- hourly news pull --> PG[(PostgreSQL<br/>news DB)]
    AF -- every 5 min transforms --> PG
    PG -. queried by .-> DS[downstream — out of scope]
```

There are really only two moving ingestion paths. The **streaming path** is
the trade-streamer: a small Python Deployment that keeps a WebSocket open to
Finnhub, aggregates ticks in memory, and flushes one OHLCV document per
symbol per second into MongoDB. The **scheduled path** is Airflow: one DAG
pulls news from the REST endpoint every hour, another rolls the raw
second-bars into minute-bars every two minutes, and three more DAGs run
every five minutes to stitch news against trades, flag anomalies, and
refresh a per-company summary.

Everything downstream of that — notebooks, dashboards, backtesting — reads
from Postgres only. We keep the raw MongoDB collection around for
historical replay but we don't expect analysts to touch it directly.

## The five DAGs

All of them live in [`postgres_/dags/`](postgres_/dags/) and share
connection settings via [`config.py`](postgres_/dags/config.py). All of
them have `catchup=False` and retry with exponential back-off, because if
Finnhub is rate-limiting us or MongoDB is doing a replica-set failover,
the right thing is to wait and try again, not to pile up a backlog.

**`news_ingestion`** runs hourly. It hits Finnhub's `GET /company-news`
for each symbol on our watchlist, pulls the last 30 days, and bulk-inserts
into `news` with `ON CONFLICT DO NOTHING` on `(symbol, headline,
timestamp)`. Hourly is enough for a news feed that updates at minute-to-
hour cadence, and the 30-day look-back means late-published articles
never get missed.

**`trade_aggregation`** runs every two minutes. It reads the last ten
minutes of per-second documents from MongoDB, groups them by
`(symbol, minute)`, computes open/high/low/close/VWAP/volume, and upserts
into `trade_bars_1m`. The ten-minute look-back is deliberately longer
than the two-minute cadence — it's the overlap that lets us absorb
out-of-order or late-arriving ticks without special-casing them. The
upsert on `(symbol, window_start)` makes that safe.

**`event_windowing`** runs every five minutes and has two tasks. The
first task finds every news article that doesn't yet have event-window
rows, joins it against `trade_bars_1m` within
`[timestamp − 15 min, timestamp + 60 min)`, and writes the two `pre` /
`post` aggregate rows into `news_event_windows`. The second task joins
those two rows together and computes the percent changes into
`news_reactions`. They run as `t1 >> t2` in the same DAG because the
second one logically depends on the first, but both are idempotent on
their own so a partial run is not a disaster.

**`anomaly_detection`** runs every five minutes. It builds a per-symbol
baseline (mean and stddev of `total_volume` over the last four hours of
minute-bars, excluding symbols with too few data points), then looks at
every post-news window that doesn't already have an alert, computes a
z-score against the baseline, and writes any window above 2σ into
`anomaly_alerts`. A `NOT EXISTS` guard on `news_id` keeps it from
double-alerting.

**`company_summary`** runs every five minutes. It produces one row per
active symbol with the last price, news count in the last 24 h, average
and max price move from `news_reactions`, average volume change, and
anomaly count in the last 4 h. Primary key is
`(symbol, summary_time)`, so the table doubles as a time-series of
snapshots if you keep it around.

The choice of five minutes for the three consumer DAGs wasn't arbitrary.
A news article published at time `t` has its post-window close at
`t + 60 min`; running the consumers every 5 min means the resulting
reaction row, anomaly alert, and updated summary are all visible within
at most 5 minutes of the window closing. That felt like a reasonable
upper bound on latency for an analyst who's watching a dashboard.

The only intra-DAG dependency is inside `event_windowing`
(`build_event_windows >> compute_reactions`). Everywhere else we
deliberately kept DAGs small — one task each — so any one of them can
fail and be rerun without dragging the others down with it.

## Why we picked what we picked

The course showed us a lot of options for each layer. For every decision
below we'll say what we chose, what the obvious alternatives were, and
why we didn't go with them.

**Orchestration: Airflow 2.8 with LocalExecutor.** The honest alternative
was `cron` plus a handful of Python scripts, and we thought about it for
about ten minutes before discarding it. No retries, no DAG graph, no UI
to look at when something breaks at 3 a.m. Prefect and Dagster are nicer
in some ways but we hadn't used them in class and didn't want to spend
the weekend learning a new orchestrator. Spark Structured Streaming was
massively overkill: our data volume is one document per symbol per
second, which is small. Airflow was the obvious choice — it was in the
course material, it has the UI the graders will look at, and
LocalExecutor is plenty for five small DAGs. We explicitly did not want
to stand up a Celery cluster for a project this size.

**Streaming consumer: dedicated Deployment, not an Airflow sensor.**
Airflow does have sensors, and we briefly considered writing a
"WebsocketSensor" that just stayed connected forever. That's a bad idea —
Airflow's scheduler isn't designed for tasks that run for weeks, and a
long-running task would pin a worker slot forever. Kafka was the other
option, as a buffer between the WebSocket and MongoDB. But at one message
per symbol per second, there's no buffering problem to solve, and
standing up a Kafka broker on our cluster would've more than doubled the
ops surface. A tiny Deployment running `stream_trades.py` turned out to
be the simplest thing that works, and `kubectl rollout restart` is our
reconnect story if the WebSocket drops.

**Scheduling style: time-based, not data-driven triggers.** Airflow 2.x
has Datasets, which let you trigger a DAG when another DAG produces a
new row. It's elegant for a "run `event_windowing` when a new news row
appears" design. We went with plain time-based schedules anyway, for two
reasons. First, Finnhub's news API is poll-only — we have to wake up and
ask it anyway, so a Dataset wouldn't save us anything. Second, the
consumer DAGs are cheap enough that running every five minutes costs
nothing, even when there's nothing new to do. Simpler beat cleverer.

**Raw trade store: MongoDB replica set, not Postgres or Kafka.** We
already had MongoDB running from LAB6, with three nodes and an index on
`(symbol, timestamp)`. That covers the range queries that
`trade_aggregation` needs. Putting raw ticks into Postgres would've
worked too, but our Postgres is a single pod and we were more worried
about write throughput on bursty seconds than about SQL features for
something we never query with SQL. Parquet on MinIO (LAB7B) was tempting
for append-only data, but we'd have had to build our own indexing for
the "give me the last 10 minutes for this symbol" query. MongoDB gave
us that for free.

**Curated store: PostgreSQL, not Mongo.** This one is really about
SQL joins. The whole point of the curated layer is that an analyst can
join `news` against `trade_bars_1m` against `news_reactions` in one
query. You can do that in MongoDB's aggregation pipeline, but it's
painful, and every analyst we know reaches for SQL first. The LAB5 PV
pattern gave us durable Postgres storage on the cluster without any
extra work. `ON CONFLICT DO UPDATE` is what makes all our DAGs
idempotent — that alone would've been enough reason to pick Postgres.
BigQuery / Snowflake were not realistic because the project has to run
on cluster2 with no external dependencies; DuckDB isn't a multi-writer
server, so it doesn't work when multiple DAGs want to insert
concurrently.

**DAG delivery: baked into the Airflow image.** The alternatives are
`git-sync` (a side-car that pulls DAGs from a repo) or an NFS mount.
Git-sync adds a side-car container and a token to manage; NFS adds
another PV and a copy step. Baking the DAGs into the image means a
rebuild and `kubectl rollout restart` takes about thirty seconds, and
we already had the LAB7B registry running, so it was basically free.
The trade-off is that you can't hot-swap DAGs — you have to rebuild —
but we're a team of three and we'd rather have immutable images.

**Cluster platform: MicroK8s cluster2.** This was a project requirement,
not really a choice. Docker Compose is in the repo for local development
([`docker-compose.yml`](docker-compose.yml)) but the grading criteria
specifically says "must run on cluster2". Everything we use was already
there from the labs — LAB3A for the cluster, LAB5 for the storage
pattern, LAB6 for MongoDB, LAB7B for the registry.

## How we handled the ambiguity in the prompt

The prompt listed five specific things to worry about. Each one has a
concrete answer in the code.

*Duplicate news articles* are deduplicated by a unique constraint on
`(symbol, headline, timestamp)` with `ON CONFLICT DO NOTHING` at insert
time ([`news_ingestion_dag.py`](postgres_/dags/news_ingestion_dag.py)).

*Delayed publication* doesn't cause articles to miss their own windows
because we pull the last 30 days every hour and every window is anchored
to `news.timestamp`, which is the article's publication time, not the
ingestion time.

*Out-of-order trade messages* are absorbed at two places. The streamer
does per-second aggregation in memory, so ticks that are a second late
just extend the current bar. The minute-bar DAG re-aggregates the last
10 minutes on every run and upserts, so bigger slips land in the right
minute anyway.

*Missing fields* are handled by using `.get(...)` in the Python code and
NULL-safe aggregation in the SQL. The unique key on `news` deliberately
doesn't depend on optional fields.

*"Which trades count as related to a news item?"* was the one we had to
just pick. We picked: same symbol, minute-bar falls in
`[news.timestamp − PRE_WINDOW_MIN, news.timestamp + POST_WINDOW_MIN)`.
Both constants are in [`config.py`](postgres_/dags/config.py). If a
downstream user disagrees with the definition, it's a one-line edit and
a re-run.

## Things you'd change to operate it

All the knobs are in three places. Watchlist of streamed symbols is in
[`watchlist.json`](watchlist.json), which the streamer picks up via a
ConfigMap. The news DAG's list of symbols is hardcoded in
[`news_ingestion_dag.py`](postgres_/dags/news_ingestion_dag.py) — we
call this out as a known duplication below. Pre/post window lengths,
anomaly z-score threshold, and baseline horizon are all in
[`config.py`](postgres_/dags/config.py). Database credentials come from
the `trading-secrets` Secret and `trading-config` ConfigMap; the deploy
guide in [`k8s/README.md`](k8s/README.md) shows how those get created
from `.env`.

Adding a symbol to the streamed watchlist is edit `watchlist.json`,
re-apply the ConfigMap, `kubectl rollout restart deployment/trade-streamer`.
Changing DAG code is rebuild the Airflow image, push it,
`kubectl rollout restart deployment/airflow`. Checking that everything
is healthy is `bash k8s/healthcheck.sh` on any cluster node — it walks
every pod, every Postgres table, and every DAG, and prints a
colour-coded pass/fail.

## Who worked on what

The `default_args.owner` field on each DAG is the source of truth, but
the rough split is:

Supawich wrote the WebSocket streamer ([`stream_trades.py`](realtime_ingestion/stream_trades.py)),
designed the MongoDB schema and indexes, and did most of the cluster
deployment. Zhengyang wrote the news ingestion DAG, figured out the
Finnhub REST pagination and rate limits, and made the deduplication
logic work. Kye wrote the three transform DAGs
(`trade_aggregation`, `event_windowing`, `anomaly_detection`,
`company_summary`), designed the Postgres schema, and put together the
health-check script and these submission docs.

The five DAGs map to the downstream use-cases roughly like this:
U1 (news-to-market reaction) and U2 (event-centered windows) are
`event_windowing`; U3 (abnormal activity) is `anomaly_detection`;
U4 (unified company view) and U5 (screening / monitoring) are
`company_summary`; U6 (historical replay) is the raw MongoDB
collection plus `trade_bars_1m`.

## Things we know we didn't do

We're running Airflow in LocalExecutor — webserver and scheduler in one
pod. It's fine for five small DAGs. If the project grew to dozens of
DAGs or we needed real parallelism, we'd move to CeleryExecutor and add
Redis, but we haven't needed to.

The watchlist is defined in two places. The streamer reads
`watchlist.json` from a ConfigMap, which is nice because you can change
it without rebuilding. The news DAG has a hard-coded `SYMBOLS` list at
the top of the file, which isn't nice. Merging those so both read from
the same ConfigMap is the first cleanup we'd do if we kept working on
this.

There's no exchange-calendar awareness. During US-market-closed hours,
the equity symbols produce empty minute-bars and the reaction tables
don't update for them. We put `BINANCE:BTCUSDT` on the watchlist
specifically because crypto trades 24/7 and keeps the pipeline
verifiable outside market hours.

Sentiment scores and article classification columns aren't populated.
The `news` table is designed to get them added as new columns later,
and the downstream tables join on `news_id`, which is stable, so a
future `news_enrichment` DAG can fill them in without anyone else
noticing. We just didn't have time this quarter.

The free-tier Finnhub rate limits will bite us if we grow the watchlist
past ten symbols or so. The hourly news fetch does one API call per
symbol and doesn't page, so we'd need to add throttling and page
handling before scaling up.
