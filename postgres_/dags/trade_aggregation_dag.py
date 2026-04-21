# dags/trade_aggregation_dag.py
#
# MongoDB trades (second-level OHLCV) -> PostgreSQL trade_bars_1m (minute-level)
#
# Jack already aggregates raw trades into per-second OHLCV bars in MongoDB.
# This DAG re-aggregates those into 1-minute bars for PostgreSQL.
#
# Jack's MongoDB document:
# {
#     symbol: "AAPL",
#     timestamp: 1713619320000,    (ms)
#     open: 150.25,
#     high: 150.45,
#     low: 150.20,
#     close: 150.40,
#     volume: 1250000,
#     trade_count: 342,
#     ingested_at: ISODate(),
#     source: "finnhub_websocket"
# }
#
# Runs every 2 minutes

import os, sys
from datetime import datetime, timedelta, timezone
from collections import defaultdict

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(__file__))
from config import PG_CONN, MONGO_URI, MONGO_DB, MONGO_TRADES_COLLECTION


def aggregate_trades(**context):
    from pymongo import MongoClient
    import psycopg2
    import psycopg2.extras

    # pull last 10 min of second-level bars from mongo
    mongo = MongoClient(MONGO_URI)
    collection = mongo[MONGO_DB][MONGO_TRADES_COLLECTION]

    cutoff_ms = int((datetime.now(timezone.utc) - timedelta(minutes=10)).timestamp() * 1000)

    docs = list(collection.find(
        {"timestamp": {"$gte": cutoff_ms}},
        {"symbol": 1, "timestamp": 1,
         "open": 1, "high": 1, "low": 1, "close": 1,
         "volume": 1, "trade_count": 1, "_id": 0}
    ))
    mongo.close()

    if not docs:
        print("No data in last 10 min")
        return

    print(f"Got {len(docs)} second-bars from MongoDB")

    # group by (symbol, minute)
    buckets = defaultdict(list)
    for d in docs:
        ts = datetime.fromtimestamp(d["timestamp"] / 1000, tz=timezone.utc)
        minute = ts.replace(second=0, microsecond=0)
        buckets[(d["symbol"], minute)].append({
            "ts":          ts,
            "open":        float(d["open"]),
            "high":        float(d["high"]),
            "low":         float(d["low"]),
            "close":       float(d["close"]),
            "volume":      int(d["volume"]),
            "trade_count": int(d.get("trade_count", 0)),
        })

    # aggregate seconds -> minutes
    bars = []
    for (symbol, minute), secs in buckets.items():
        secs.sort(key=lambda x: x["ts"])

        total_vol = sum(s["volume"] for s in secs)
        total_tc  = sum(s["trade_count"] for s in secs)

        # vwap: approximate using close * volume as weight
        vwap = (
            sum(s["close"] * s["volume"] for s in secs) / total_vol
            if total_vol > 0 else secs[0]["close"]
        )

        bars.append((
            symbol,
            minute,                             # window_start
            minute + timedelta(minutes=1),       # window_end
            secs[0]["open"],                     # open = first second's open
            max(s["high"] for s in secs),        # high = max of all seconds
            min(s["low"] for s in secs),         # low = min of all seconds
            secs[-1]["close"],                   # close = last second's close
            round(vwap, 4),
            total_vol,
            total_tc,
        ))

    print(f"Built {len(bars)} minute-bars")

    # upsert into postgres
    conn = psycopg2.connect(**PG_CONN)
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, """
            INSERT INTO trade_bars_1m
                (symbol, window_start, window_end,
                 open, high, low, close, vwap,
                 total_volume, trade_count)
            VALUES %s
            ON CONFLICT (symbol, window_start)
            DO UPDATE SET
                open = EXCLUDED.open, high = EXCLUDED.high,
                low = EXCLUDED.low, close = EXCLUDED.close,
                vwap = EXCLUDED.vwap,
                total_volume = EXCLUDED.total_volume,
                trade_count = EXCLUDED.trade_count
        """, bars)
    conn.commit()
    conn.close()
    print(f"Wrote {len(bars)} bars to postgres")


with DAG(
    dag_id="trade_aggregation",
    default_args={"owner": "kye", "retries": 2, "retry_delay": timedelta(minutes=1)},
    schedule_interval="*/2 * * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["transform", "trades"],
) as dag:

    PythonOperator(task_id="aggregate_trades", python_callable=aggregate_trades)
