# Real-time Trade Analysis — Project #5

An end-to-end data pipeline that ingests real-time trade events from the
Finnhub WebSocket API and (in future iterations) company news from the
Finnhub REST API, enabling downstream analyses that relate trading
behaviour to company news events.

This repository currently contains the **local minimum viable skeleton**
that runs entirely on a single machine via `docker compose`. Kubernetes
deployment, the news poller, the correlator, and MinIO archival will be
added incrementally.

## Architecture (current skeleton)

```
 Finnhub WebSocket
        │
        ▼
 ┌────────────────┐      ┌──────────────┐      ┌─────────────────┐
 │ trade-producer │ ───▶ │   Redpanda   │ ───▶ │ trade-consumer  │
 │  (Python, WS)  │      │  (Kafka API) │      │ (Python, batch) │
 └────────────────┘      └──────────────┘      └────────┬────────┘
                                                        │
                                                        ▼
                                               ┌─────────────────┐
                                               │   PostgreSQL    │
                                               │   trades_raw    │
                                               └────────┬────────┘
                                                        │
                                                        ▼
                                               ┌─────────────────┐
                                               │ Flask Dashboard │
                                               │  localhost:5050 │
                                               └─────────────────┘
```

| Component | Technology | Role |
|---|---|---|
| `redpanda` | Redpanda (Kafka-compatible) | Durable message bus for decoupling producers and consumers |
| `postgres` | PostgreSQL 16 | Curated store for trade events |
| `trade-producer` | Python 3.11 + `websocket-client` + `kafka-python` | Subscribes to the Finnhub WebSocket and publishes each trade to the `trades.raw` topic |
| `trade-consumer` | Python 3.11 + `kafka-python` + `psycopg` | Consumes `trades.raw` in batches and inserts into `trades_raw` |
| `dashboard` | Python 3.11 + Flask | Simple web UI showing latest prices, per-symbol counts, and the last 50 trades |

## Prerequisites

- Docker Desktop (or equivalent) running. Confirm with:
  ```bash
  docker --version
  docker compose version
  docker info | grep -i "server version"
  ```
- A Finnhub account and API token: <https://finnhub.io/> (free tier is sufficient)
- No other tooling required. You do **not** need Kubernetes, a container registry, or Python installed on the host.

## First-time setup

```bash
cd PRJ

# 1. Create your local .env from the template. This file is gitignored.
cp .env.example .env

# 2. Edit .env and set FINNHUB_TOKEN to your own token.
#    Optionally change SYMBOLS to a different watchlist.
#    Example values for SYMBOLS:
#      AAPL,MSFT,TSLA,BINANCE:BTCUSDT
```

**Never commit `.env`.** The API token it contains is a secret. The file
`.env.example` is the safe, committed template.

## Run

```bash
# Build images and start the full stack in the background
docker compose up -d --build

# Watch trades flow end-to-end
docker compose logs -f trade-producer trade-consumer

# Open the dashboard (auto-refreshes every 5 seconds)
open http://localhost:5050
```

Crypto symbols such as `BINANCE:BTCUSDT` stream 24/7, which is useful
when US stock markets are closed.

## Inspecting data

```bash
# PostgreSQL — how many trades per symbol
docker exec -it postgres psql -U pipeline -d market \
  -c "SELECT symbol, COUNT(*) FROM trades_raw GROUP BY 1 ORDER BY 2 DESC;"

# PostgreSQL — open an interactive shell
docker exec -it postgres psql -U pipeline -d market

# Redpanda — peek at raw Kafka messages
docker exec -it redpanda rpk topic consume trades.raw --num 5
```

## Stop / reset

```bash
docker compose down        # stop containers, keep data volume
docker compose down -v     # stop containers and wipe PostgreSQL data
```

## Service endpoints

| Service | Host port | Purpose |
|---|---|---|
| Dashboard | 5050 | Flask web UI |
| PostgreSQL | 5432 | Direct DB access (e.g. DBeaver) |
| Redpanda (Kafka) | 19092 | External Kafka client access |

> Port `5000` is avoided on macOS because it is used by AirPlay Receiver
> by default.

## Data model

Single table `trades_raw`:

| Column | Type | Notes |
|---|---|---|
| `id` | BIGSERIAL | Internal primary key |
| `symbol` | TEXT | Ticker, e.g. `AAPL` |
| `price` | NUMERIC(18,6) | Trade price |
| `volume` | NUMERIC(18,6) | Trade volume |
| `trade_ts` | TIMESTAMPTZ | Exchange-reported trade time (UTC) |
| `conditions` | TEXT[] | Finnhub condition codes |
| `ingested_at` | TIMESTAMPTZ | When our pipeline saw the event |

Plus a convenience view `latest_per_symbol` used by the dashboard.

## Project layout

```
PRJ/
├── .env.example              # Template for required env vars
├── .gitignore                # Excludes .env and build artefacts
├── docker-compose.yml        # Local stack definition
├── README.md                 # This file
├── sql/
│   └── init.sql              # Postgres schema (auto-loaded on first boot)
├── ingestion/
│   └── trade_producer/       # WebSocket → Kafka
├── processing/
│   └── trade_consumer/       # Kafka → Postgres
└── serving/
    └── dashboard/            # Flask web UI
```

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `port 5000: address already in use` | macOS AirPlay Receiver | Dashboard now uses 5050; disable AirPlay Receiver in System Settings if needed |
| `ports are not available: 5432` | Local Postgres already running | Stop it, or change the host port mapping in `docker-compose.yml` |
| `NoBrokersAvailable` in producer logs | Redpanda still warming up | Retries automatically; wait ~15s |
| Dashboard shows no trades | Finnhub token missing / invalid, or no symbols streaming | Check `docker compose logs trade-producer` for auth errors; include a crypto symbol to verify outside market hours |
| Want to reset everything | — | `docker compose down -v && docker compose up -d --build` |

## Roadmap

Planned additions (not yet implemented):

1. **News poller** — periodic CronJob-style container pulling `/api/v1/company-news` and publishing to a `news.raw` Kafka topic
2. **Correlator** — joins news events with surrounding trade windows (e.g. 15 min before, 60 min after) into a curated `news_event_window` table
3. **MinIO raw archive** — long-term storage of unmodified trade and news events for historical replay
4. **Postgres partitioning** — range partition `trades_raw` by day for write-heavy workloads
5. **Kubernetes deployment** — migrate the local stack to the cluster used in prior labs
