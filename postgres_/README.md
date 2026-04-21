# Kye — PostgreSQL Schema + Airflow DAGs

## Architecture

```
Jack:      Finnhub WebSocket -> MongoDB (trading_data.trades)
Zhanyang:  Finnhub REST -> Airflow -> PostgreSQL (news table)

  Kye's DAGs:
  trade_aggregation   reads MongoDB trades     -> writes trade_bars_1m
  event_windowing     reads news + trade_bars  -> writes news_event_windows + news_reactions
  anomaly_detection   reads event windows      -> writes anomaly_alerts
  company_summary     reads all tables         -> writes company_summary

Yiheng:    queries PostgreSQL tables for analysis
```

## Requirements covered

| # | Requirement | Implementation |
|---|---|---|
| 1 | News-to-Market Reaction | news_reactions (event_windowing DAG) |
| 2 | Event-Centered Windows  | news_event_windows (event_windowing DAG) |
| 3 | Abnormal Activity       | anomaly_alerts (anomaly_detection DAG) |
| 4 | Unified Company View    | company_summary (company_summary DAG) |
| 5 | Screening/Monitoring    | company_summary (company_summary DAG) |
| 6 | Historical Replay       | MongoDB raw + PostgreSQL curated |



## Data sources

**Jack's MongoDB** (trading_data.trades):
```json
{ "symbol": "AAPL", "timestamp": 1713619320000, "open": 150.25,
  "high": 150.45, "low": 150.20, "close": 150.40,
  "volume": 1250000, "trade_count": 342 }
```

**Zhanyang's PostgreSQL** (news table):
```
id SERIAL PRIMARY KEY, symbol VARCHAR(20), headline TEXT,
source VARCHAR(100), url TEXT, timestamp TIMESTAMP, ingested_at TIMESTAMP
```

## IMPORTANT: symbol mismatch

Jack tracks:     AAPL, NVDA, BINANCE:BTCUSDT
Zhanyang tracks: AAPL, AMZN, MSFT

Only AAPL overlaps. event_windowing JOINs on symbol so non-overlapping
symbols won't produce results. Team needs to align watchlists.
