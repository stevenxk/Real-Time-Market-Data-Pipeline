import os


SYMBOLS = ["AAPL", "NVDA", "BINANCE:BTCUSDT"]
PG_CONN = {
    "host":     os.environ.get("POSTGRES_HOST", "postgres"),
    "port":     int(os.environ.get("POSTGRES_PORT", 5432)),
    "dbname":   os.environ.get("POSTGRES_DB", "marketdb"),
    "user":     os.environ.get("POSTGRES_USER", "pipeline"),
    "password": os.environ.get("POSTGRES_PASSWORD", "pipeline"),
}

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB  = os.environ.get("MONGO_DB", "trading_data")
MONGO_TRADES_COLLECTION = "trades"

PRE_WINDOW_MIN  = 15
POST_WINDOW_MIN = 60

Z_SCORE_THRESHOLD = 2.0
BASELINE_HOURS    = 4
