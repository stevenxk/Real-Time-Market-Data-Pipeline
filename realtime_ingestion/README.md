# Real-time Trade Ingestion Service

Streams trades from Finnhub WebSocket API and stores per-second OHLCV data in MongoDB.

## Quick Start

**Installation**:

```bash
pip install -r requirements.txt
python stream_trades.py
```

## Setup

**1. Environment** (at `/PRJ/.env`, shared with team)

port forward your mongo pod then paste it there
```
FINNHUB_API_KEY=your_key_here
MONGODB_URI=mongodb://username:password@localhost:27017
MONGODB_DB=trading_data
MONGODB_COLLECTION=trades
```

**2. Symbols** (`watchlist.json`)
```json
{
  "symbols": ["AAPL", "NVDA", "BINANCE:BTCUSDT"]
}
```

P.S. Use crypto (BINANCE:BTCUSDT) for 24/7 testing. Stocks only trade 9:30 AM - 4:00 PM EST, Mon-Fri.

## Docker

Use this to test on local not on cluster

```bash
docker-compose build
docker-compose up -d
docker-compose logs -f trade-streamer
docker-compose down
```

## MongoDB

OHLCV in second timeframe should look like this shit:

```javascript
{
  symbol: "AAPL",
  timestamp: 1713619320000,
  open: 150.25,
  high: 150.45,
  low: 150.20,
  close: 150.40,
  volume: 1250000,
  trade_count: 342,
  ingested_at: ISODate(),
  source: "finnhub_websocket"
}
```

Verify data:
```bash
mongosh
use trading_data
db.trades.countDocuments()
db.trades.find({symbol: "AAPL"}).sort({timestamp: -1}).limit(5)
```