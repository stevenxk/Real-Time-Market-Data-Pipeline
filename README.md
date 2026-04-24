# Real-time Trade Analysis Pipeline — Team 18

This is our class project: a small data pipeline that joins Finnhub's live trade
stream with their company-news feed so downstream analysts can study how the
market reacts around news events. It runs on our MicroK8s cluster (cluster2)
and reuses pieces we built in the labs — Postgres with PVs from LAB5, the
MongoDB replica set from LAB6, and the local container registry from LAB7B.

We only build the *pipeline*. Everything downstream of the curated Postgres
tables — notebooks, dashboards, backtesters, ML — is out of scope on purpose.
The goal is to make those downstream things easy to write, not to write them
ourselves.

## What's in this folder

- [`REQUIREMENTS.md`](REQUIREMENTS.md) — what downstream needs from us and how
  each need maps to a curated table. This is the "contract" side of the
  submission.
- [`DESIGN.md`](DESIGN.md) — how the pipeline is actually built, the five DAGs
  and their schedules, and why we picked the tech stack we did (with the
  alternatives we considered from the course).
- [`k8s/README.md`](k8s/README.md) — step-by-step deploy guide for the cluster.
- [`k8s/healthcheck.sh`](k8s/healthcheck.sh) — one command that checks every
  piece is alive and prints a colour-coded pass/fail.
- [`postgres_/dags/`](postgres_/dags/) — the five Airflow DAGs.
- [`realtime_ingestion/`](realtime_ingestion/) — the WebSocket streamer that
  runs as its own Deployment.
- [`postgres_/init.sql`](postgres_/init.sql) — the curated schema.

## How the pieces fit together

```mermaid
flowchart LR
    FH_WS[Finnhub WebSocket] --> TS[trade-streamer pod]
    FH_REST[Finnhub company-news REST] --> AF[Airflow]
    TS --> MONGO[(MongoDB<br/>per-second OHLCV)]
    AF -- hourly news fetch --> PG[(PostgreSQL)]
    MONGO -- every 2 min --> AF
    AF -- every 5 min --> PG
    PG -. queried by .-> DS[downstream<br/>out of scope]
```

Two ingestion paths meet in Postgres. The streamer keeps a WebSocket open to
Finnhub and rolls raw ticks up into one OHLCV document per symbol per second in
MongoDB. Airflow handles everything else on a schedule: it fetches news every
hour, rolls second-bars into minute-bars every two minutes, and every five
minutes it stitches news against trades, flags anomalies, and refreshes a
per-company summary table.

The full architecture diagram and the reasoning behind each choice is in
[`DESIGN.md`](DESIGN.md).

## Running it on the cluster

Short version, assuming MongoDB (LAB6) and the local registry (LAB7B) are
already up:

```bash
# fill in Finnhub keys and a Postgres password
cp .env.example .env
$EDITOR .env

# then follow k8s/README.md parts 1–9 — build images, push, apply manifests
# when it's done, verify:
bash k8s/healthcheck.sh

# Airflow UI on any node, port 30080, login admin / admin
```

Every command we ran to stand this up is in [`k8s/README.md`](k8s/README.md).
The troubleshooting table at the bottom of that file has the gotchas we hit
(kubeconfig pointing at the wrong API server caught us out on the first try —
run kubectl on node0 with `microk8s kubectl` and that goes away).

## What it produces

Once it's running for a while you should see rows in these Postgres tables:

- `news` — company-news articles pulled hourly, deduplicated on
  `(symbol, headline, timestamp)`.
- `trade_bars_1m` — minute-bar OHLCV with VWAP, rolled up from the raw
  second-bars in MongoDB.
- `news_event_windows` — for every news article, a "pre" and "post" aggregate
  of price and volume (defaults are 15 min before / 60 min after, configurable
  in [`config.py`](postgres_/dags/config.py)).
- `news_reactions` — one row per news article with the percent change in price
  and volume from pre to post.
- `anomaly_alerts` — post-news windows whose volume is more than two standard
  deviations above the symbol's rolling four-hour baseline.
- `company_summary` — a per-symbol snapshot refreshed every five minutes:
  last price, news count in the last 24 h, average and max price move, average
  volume change, anomaly count in the last 4 h.

Those six tables are exactly what covers the six downstream use-cases the
prompt asked for. The mapping is spelled out in
[`REQUIREMENTS.md`](REQUIREMENTS.md).

## Who did what

- **Supawich** — the WebSocket streamer (`stream_trades.py`), MongoDB schema
  and indexes, most of the cluster deployment.
- **Zhengyang** — the `news_ingestion` DAG, Finnhub REST integration,
  deduplication logic.
- **Kye** — the three curated-transform DAGs (`trade_aggregation`,
  `event_windowing`, `anomaly_detection`, `company_summary`), Postgres schema,
  plus the health-check script and the submission docs.

A more detailed mapping of use-case → DAG → owner is at the bottom of
[`DESIGN.md`](DESIGN.md).

## Things we know we didn't do

We list these honestly in [`DESIGN.md`](DESIGN.md) too, but the short version:

- We run Airflow in LocalExecutor mode (webserver + scheduler in one pod).
  It's plenty for five small DAGs. Scaling past that would mean
  CeleryExecutor + Redis.
- The watchlist is defined in two places: the streamer reads
  [`watchlist.json`](watchlist.json) from a ConfigMap, but the news DAG
  hard-codes its `SYMBOLS` list. Merging those is the first cleanup we'd do.
- There's no exchange-calendar awareness. During market close the equity
  symbols produce empty minute-bars; we added `BINANCE:BTCUSDT` to the
  watchlist so something is always flowing and the pipeline is always
  verifiable.
- Sentiment / article-classification columns are not populated yet. The
  schema is designed to let us add them later without a breaking change —
  just new columns on `news` or a new `news_enrichment` DAG.
