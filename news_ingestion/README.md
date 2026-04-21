# News Ingestion Service

Streams financial news from Finnhub WebSocket API and stores to PostgreSQL.

## Quick Start

**Prerequisites**: Python 3.11+, PostgreSQL, Finnhub API key

```bash
pip install -r requirements.txt
python news_ingestion.py
```

## Setup

**1. Environment** (at `/PRJ/.env`, shared)
```
FINNHUB_API_KEY=your_key_here
POSTGRES_URI=postgresql://user:password@localhost:5432/news
```

**2. Symbols** (`watchlist.json`)
```json
{
  "symbols": ["AAPL", "NVDA", "BINANCE:BTCUSDT"]
}
```

## Docker

```bash
docker-compose build news-ingestion
docker-compose up -d news-ingestion
docker-compose logs -f news-ingestion
```

## Database

Table `news`:
```sql
id SERIAL PRIMARY KEY
symbol VARCHAR(20)
headline TEXT
source VARCHAR(100)
url TEXT
timestamp TIMESTAMP
ingested_at TIMESTAMP
```

Query latest news:
```bash
psql -c "SELECT * FROM news ORDER BY timestamp DESC LIMIT 10"
```