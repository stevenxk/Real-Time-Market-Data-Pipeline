from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timezone, timedelta
from airflow.utils.dates import days_ago
import logging

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------ #
#  Config                                                              #
# ------------------------------------------------------------------ #

SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN"]
MONGO_DB_NAME = "trading_data"
MONGO_COLLECTION = "trades"
WATERMARK_VAR_KEY = "mongo_to_pg_watermark"
BATCH_SIZE = 1000

MONGO_CONN_ID = "mongo_market_data"
POSTGRES_CONN_ID = "postgres_analytics"

# ------------------------------------------------------------------ #
#  Task 1: Read watermark                                              #
# ------------------------------------------------------------------ #

def task_get_watermark(**context):
    raw = Variable.get(WATERMARK_VAR_KEY, default_var=None)
    if raw is None:
        logger.info("No watermark found, starting from epoch.")
        watermark = datetime(1970, 1, 1, tzinfo=timezone.utc)
    else:
        watermark = datetime.fromisoformat(raw)
        logger.info(f"Watermark loaded: {watermark.isoformat()}")

    # XCom push: 传给下一个 task
    context["ti"].xcom_push(key="watermark", value=watermark.isoformat())

# ------------------------------------------------------------------ #
#  Task 2: Extract from MongoDB                                        #
# ------------------------------------------------------------------ #

def task_extract(**context):
    # XCom pull: 从 task_get_watermark 拿 watermark
    watermark_str = context["ti"].xcom_pull(task_ids="get_watermark", key="watermark")
    since = datetime.fromisoformat(watermark_str)

    mongo_hook = MongoHook(conn_id=MONGO_CONN_ID)
    collection = mongo_hook.get_collection(MONGO_COLLECTION, MONGO_DB_NAME)

    query = {
        "ingested_at": {"$gt": since},
        "symbol": {"$in": SYMBOLS},
    }

    docs = list(
        collection.find(query)
        .sort("ingested_at", 1)
        .batch_size(BATCH_SIZE)
    )
    logger.info(f"Fetched {len(docs)} records from MongoDB since {since.isoformat()}")

    if not docs:
        # 推空列表，下游 task 会跳过
        context["ti"].xcom_push(key="docs", value=[])
        return

    # MongoDB ObjectId 不能序列化，转成 str
    for doc in docs:
        doc["_id"] = str(doc["_id"])
        doc["ingested_at"] = doc["ingested_at"].isoformat()

    context["ti"].xcom_push(key="docs", value=docs)

# ------------------------------------------------------------------ #
#  Task 3: Transform - 聚合秒级数据到分钟级                              #
# ------------------------------------------------------------------ #

def aggregate_to_minute_bars(docs: list[dict]) -> list[dict]:
    """将秒级 OHLCV 聚合为分钟级 bars"""
    from collections import defaultdict

    # 按 (symbol, minute_timestamp) 分组
    groups = defaultdict(list)
    for doc in docs:
        try:
            ts_ms = int(doc["timestamp"])
            minute_ts = (ts_ms // 60_000) * 60_000  # 取整到分钟
            key = (doc["symbol"], minute_ts)
            groups[key].append(doc)
        except (KeyError, TypeError, ValueError) as e:
            logger.warning(f"Skipping malformed document {doc.get('_id')}: {e}")

    rows = []
    for (symbol, minute_ts), second_bars in groups.items():
        # 按时间排序
        second_bars.sort(key=lambda x: x["timestamp"])

        # 聚合 OHLCV
        opens = [float(bar["open"]) for bar in second_bars]
        highs = [float(bar["high"]) for bar in second_bars]
        lows = [float(bar["low"]) for bar in second_bars]
        closes = [float(bar["close"]) for bar in second_bars]
        volumes = [int(bar["volume"]) for bar in second_bars]
        trade_counts = [int(bar.get("trade_count", 0)) for bar in second_bars]

        total_volume = sum(volumes)

        # 计算 VWAP: 使用每秒 close 价格 * volume 的加权平均
        if total_volume > 0:
            vwap = sum(c * v for c, v in zip(closes, volumes)) / total_volume
        else:
            vwap = closes[-1]

        window_start = datetime.fromtimestamp(minute_ts / 1000, tz=timezone.utc)
        window_end = datetime.fromtimestamp((minute_ts + 60_000) / 1000, tz=timezone.utc)

        rows.append({
            "symbol": symbol,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "open": opens[0],           # 第一秒的 open
            "high": max(highs),         # 所有秒的最高价
            "low": min(lows),           # 所有秒的最低价
            "close": closes[-1],        # 最后一秒的 close
            "vwap": round(vwap, 4),
            "total_volume": total_volume,
            "trade_count": sum(trade_counts),
        })

    return rows


def task_transform(**context):
    docs = context["ti"].xcom_pull(task_ids="extract", key="docs")

    if not docs:
        logger.info("No documents to transform.")
        context["ti"].xcom_push(key="rows", value=[])
        return

    rows = aggregate_to_minute_bars(docs)
    logger.info(f"Aggregated {len(docs)} second-bars into {len(rows)} minute-bars")

    context["ti"].xcom_push(key="rows", value=rows)

# ------------------------------------------------------------------ #
#  Task 4: Load to Postgres                                            #
# ------------------------------------------------------------------ #

UPSERT_SQL = """
    INSERT INTO trade_bars_1m (
        symbol, window_start, window_end,
        open, high, low, close, vwap,
        total_volume, trade_count
    ) VALUES (
        %(symbol)s, %(window_start)s, %(window_end)s,
        %(open)s, %(high)s, %(low)s, %(close)s, %(vwap)s,
        %(total_volume)s, %(trade_count)s
    )
    ON CONFLICT (symbol, window_start)
    DO UPDATE SET
        window_end   = EXCLUDED.window_end,
        open         = EXCLUDED.open,
        high         = EXCLUDED.high,
        low          = EXCLUDED.low,
        close        = EXCLUDED.close,
        vwap         = EXCLUDED.vwap,
        total_volume = EXCLUDED.total_volume,
        trade_count  = EXCLUDED.trade_count;
"""

def task_load(**context):
    rows = context["ti"].xcom_pull(task_ids="transform", key="rows")

    if not rows:
        logger.info("No rows to load.")
        return

    pg_hook = PostgresHook(conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    try:
        for i in range(0, len(rows), BATCH_SIZE):
            chunk = rows[i : i + BATCH_SIZE]
            cursor.executemany(UPSERT_SQL, chunk)
            conn.commit()
            logger.info(f"Upserted batch {i // BATCH_SIZE + 1}: {len(chunk)} rows")
    except Exception as e:
        conn.rollback()
        logger.error(f"Upsert failed: {e}")
        raise
    finally:
        cursor.close()
        conn.close()

# ------------------------------------------------------------------ #
#  Task 5: Update watermark                                            #
# ------------------------------------------------------------------ #

def task_set_watermark(**context):
    docs = context["ti"].xcom_pull(task_ids="extract", key="docs")

    if not docs:
        logger.info("No docs processed, watermark unchanged.")
        return

    new_watermark = max(doc["ingested_at"] for doc in docs)
    Variable.set(WATERMARK_VAR_KEY, new_watermark)
    logger.info(f"Watermark updated to: {new_watermark}")

# ------------------------------------------------------------------ #
#  DAG                                                                 #
# ------------------------------------------------------------------ #

with DAG(
    dag_id="mongo_to_postgres_trade_bars",
    default_args={
        "owner": "data-team",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "email_on_failure": False,
    },
    description="Incremental sync: MongoDB raw trades → Postgres trade_bars_1m",
    schedule_interval=timedelta(minutes=5),
    start_date=days_ago(1),
    catchup=False,
    tags=["market-data", "mongo", "postgres"],
) as dag:

    t1 = PythonOperator(task_id="get_watermark", python_callable=task_get_watermark)
    t2 = PythonOperator(task_id="extract",       python_callable=task_extract)
    t3 = PythonOperator(task_id="transform",     python_callable=task_transform)
    t4 = PythonOperator(task_id="load",          python_callable=task_load)
    t5 = PythonOperator(task_id="set_watermark", python_callable=task_set_watermark)

    t1 >> t2 >> t3 >> t4 >> t5