# What our pipeline has to do

This is the "requirements" side of the project — we wrote it down before we
started writing SQL, and we stuck to it. If you want to know *how* the pipeline
is actually built, go read [`DESIGN.md`](DESIGN.md) instead; this one is just
about what we promised to deliver and why.

## The problem

Finnhub hands us two very different data sources. One is a firehose: a
WebSocket that emits every trade as it happens, which for a liquid ticker
can be tens of messages per second. The other is basically a slow-drip REST
endpoint for company news — one article at a time, pulled on demand,
updated maybe once every few minutes to a few hours.

The interesting stuff happens when you look at them together. Did the stock
move when that headline dropped? Is this volume spike related to last
night's earnings leak? Which tickers have both a lot of news and a strong
price reaction today? You can't answer any of those from trades alone, or
news alone. You need them joined, aligned in time, and aggregated into
something an analyst can actually query.

So that's what we're building. We are **not** building the analyst tools
themselves — no dashboards, no ML models, no trading logic. Just the
pipeline that makes those things writable in a notebook in five minutes
instead of five weeks.

## What "done" looks like

When the pipeline has been running for a while on cluster2, these six
tables exist in Postgres and are kept up to date:

**`news`** — every company-news article we've pulled in the last 30 days,
one row per `(symbol, headline, timestamp)`. Finnhub will sometimes return
the same article twice on back-to-back polls; the unique key makes sure we
keep one copy. The `timestamp` column is the article's *publication* time,
not our ingestion time, which matters because late-published articles
still need to line up with the trades that happened around them.

**`trade_bars_1m`** — minute-by-minute OHLCV with VWAP, rolled up from the
raw per-second documents sitting in MongoDB. We key it on `(symbol,
window_start)` so re-runs and late-arriving ticks just upsert the same
minute instead of duplicating it.

**`news_event_windows`** — two rows per news article: one for the window
before publication and one for the window after. Each row summarises
trading activity in that window (average price, total volume, how many
minute-bars we got). Our defaults are 15 minutes before and 60 minutes
after, but both numbers live in [`config.py`](postgres_/dags/config.py) so
you can change them in one place and re-run.

**`news_reactions`** — the headline-friendly version of the same thing:
one row per article, with the percent change in price and volume from
pre-window to post-window pre-computed. This is the table a
"news-to-market reaction" dashboard would read from.

**`anomaly_alerts`** — post-news windows whose volume looks weird
compared to the symbol's recent baseline. We take the mean and standard
deviation of volume over the last four hours of minute-bars, compute a
z-score for each post-news window, and log anything above 2σ. The
threshold and baseline horizon are two more knobs in `config.py`.

**`company_summary`** — a per-symbol snapshot refreshed every five
minutes. It answers, for each ticker: what was the last price, how many
news articles in the last 24 h, what was the average and worst price move
across those articles, what was the average volume change, how many
anomalies fired in the last 4 h. This is the table a
"screening / monitoring" dashboard would sit on top of.

## How that covers what the prompt asked for

The prompt gave us six downstream use-cases. Here's how the six tables
above map to them — one-to-one, by design.

**News-to-market reaction analysis** is exactly `news_reactions`. You get
one row per article with `pre_avg_price`, `post_avg_price`, `pre_volume`,
`post_volume`, and the two percent-change columns already computed. A
notebook that wants to plot reactions over time is a single `SELECT`.

**Event-centered windows** is `news_event_windows`. The pre/post split
is literally a `phase` column with two values. The window lengths are
configurable because the prompt said the exact definition "may be treated
as an assumption", so we made ours explicit and easy to change.

**Abnormal activity detection** is `anomaly_alerts`. We went with the
simplest thing that could possibly work — a z-score against a rolling
intra-day baseline — because the prompt said "support simple baseline
comparisons". Anyone who wants a smarter detector can read the same inputs
(`news_event_windows`, `trade_bars_1m`) and write their own.

**Unified company event view** is `company_summary` plus the detail
tables (`news`, `news_reactions`, `anomaly_alerts`). The summary gives you
the headline numbers for a symbol; the detail tables give you the
individual articles and windows. Joining is a straightforward SQL query on
`symbol`.

**Screening and monitoring** is meant to live downstream. We give the
dashboard the raw material (`company_summary` for the rolling stats,
`anomaly_alerts` for the flagged windows) and deliberately leave the
thresholds — what counts as "high" news activity, "strong" reaction — for
the analyst to tune. Baking thresholds into the pipeline would be the
wrong call.

**Historical replay / backtesting** is supported in two layers. The raw
per-second OHLCV documents stay in MongoDB indefinitely, so someone can
reconstruct exactly what the market looked like at any second. The curated
minute-bars (`trade_bars_1m`) plus the full `news` history are enough to
re-run any event-driven strategy we could think of.

## The stuff we knew would bite us

The prompt warned us about a handful of ambiguity problems. We treated
them as a checklist:

**Duplicate news.** Finnhub occasionally returns the same article on two
consecutive polls. We put a unique key on `(symbol, headline, timestamp)`
and use `ON CONFLICT DO NOTHING`, so duplicates just disappear at insert
time without blowing up the DAG.

**Delayed publication.** If something is stamped 10:00 but we only see it
at 10:45, we don't want it to miss its own post-window. We fetch the last
30 days of news on every hourly run, and all windows are anchored to
`news.timestamp` (the article's published time), not to when we actually
saw it.

**Out-of-order trades.** The WebSocket occasionally delivers a tick a
second or two late. The streamer aggregates per-second in memory, so small
late arrivals just extend the same second's OHLCV. For bigger slips, the
minute-bar DAG re-aggregates the last 10 minutes on every run (it runs
every 2 min) and upserts; a late tick landing inside the look-back window
just updates the minute-bar it belongs to.

**Missing fields.** Some articles come back without a `source` or `url`.
The ingestion code uses `.get(...)` with sensible defaults, and the unique
key doesn't depend on any optional field, so a missing column never
blocks a row from landing.

**"Which trades are *related* to a news item?"** This one actually
required us to pick an answer and write it down. We picked: a trade is
related if its minute-bar falls in
`[news.timestamp − 15 min, news.timestamp + 60 min)` for the same symbol.
Those two numbers are single constants, so if a downstream user disagrees
with our definition, it's a one-line change.

## Non-functional things we care about

A few commitments we think are reasonable, with the shape of the argument
for each:

*Throughput.* The WebSocket can burst to tens of messages per second for
a liquid name. The streamer down-samples to one OHLCV doc per symbol per
second before anything hits MongoDB, so the database sees a small,
predictable rate no matter how bursty the stream is.

*Freshness.* The `trade_aggregation` DAG runs every 2 min over a 10 min
window, so a closed minute-bar is visible in Postgres within about 3
minutes of event time. For news, a post-window that closed at time `t`
will show up as a `news_reactions` row within 5 min of `t`, because the
`event_windowing` DAG runs every 5 min.

*Idempotency.* Every DAG is safe to re-run. That's enforced at the
database level — primary keys plus `ON CONFLICT DO UPDATE/NOTHING`, and
`NOT EXISTS` guards where we don't have a natural unique key.

*Durability.* Postgres writes to a persistent volume (the LAB5 pattern,
[`04-postgres.yaml`](k8s/04-postgres.yaml)), and MongoDB is the three-node
replica set from LAB6. Losing a single node doesn't lose data.

*Security.* No keys or passwords in git. The real values live in `.env`
locally (gitignored) and in the `trading-secrets` Kubernetes Secret that
we create from `.env` at deploy time. The only thing checked in is a
template ([`02-secret.template.yaml`](k8s/02-secret.template.yaml))
showing which keys the Secret has to contain.

## Things we wanted to be easy to change later

Adding a new symbol. Edit [`watchlist.json`](watchlist.json), re-apply
the ConfigMap, restart the streamer. No code edit, no schema edit.

Adding sentiment scores or article classification. The `news` table is
meant to be extended additively — just add columns, or have a future
`news_enrichment` DAG fill in new ones. Downstream tables join on
`news_id`, which never changes, so nothing breaks.

Adding a new streaming event type (minute-bars from another exchange,
say). New Mongo collection, new aggregation DAG, same curated tables.
Everything else is untouched.

## How to tell it's actually working

When someone stands this up from scratch on cluster2, these six things
should all be true:

1. The `trade-streamer` pod is `Running` and MongoDB's
   `trading_data.trades` count is going up.
2. The `news_ingestion` DAG has had at least one successful run and
   `news` has rows in it.
3. The `trade_aggregation` DAG has had at least one successful run and
   `trade_bars_1m` has rows in it.
4. For any article whose `timestamp + 60 min` has already passed, there
   are matching `pre` and `post` rows in `news_event_windows` and a row
   in `news_reactions`.
5. The `anomaly_detection` and `company_summary` DAGs run cleanly and
   `company_summary` has at least one row per active symbol.
6. [`k8s/healthcheck.sh`](k8s/healthcheck.sh) exits zero.

The first five are what the pipeline has to produce; the sixth is just
the automated version of checking the first five.
