import json
import logging
import os
import time
from datetime import datetime, timezone

import psycopg
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [consumer] %(message)s",
)
log = logging.getLogger()

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
TRADES_TOPIC = os.environ.get("TRADES_TOPIC", "trades.raw")
PG_DSN = (
    f"host={os.environ['PGHOST']} "
    f"user={os.environ['PGUSER']} "
    f"password={os.environ['PGPASSWORD']} "
    f"dbname={os.environ['PGDATABASE']}"
)

INSERT_SQL = """
    INSERT INTO trades_raw (symbol, price, volume, trade_ts, conditions)
    VALUES (%s, %s, %s, %s, %s)
"""

BATCH_SIZE = 100
BATCH_TIMEOUT_MS = 1000


def build_consumer() -> KafkaConsumer:
    while True:
        try:
            return KafkaConsumer(
                TRADES_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="trade-consumer",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                max_poll_records=BATCH_SIZE,
            )
        except NoBrokersAvailable:
            log.warning("Kafka not ready at %s, retrying in 3s", KAFKA_BOOTSTRAP)
            time.sleep(3)


def to_row(event: dict) -> tuple | None:
    symbol = event.get("symbol")
    price = event.get("price")
    volume = event.get("volume")
    ts_ms = event.get("trade_ts_ms")
    if not symbol or price is None or volume is None or ts_ms is None:
        return None
    trade_ts = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return (symbol, price, volume, trade_ts, event.get("conditions") or [])


def main():
    consumer = build_consumer()
    log.info("Consumer ready; listening on %s", TRADES_TOPIC)

    with psycopg.connect(PG_DSN, autocommit=False) as conn:
        while True:
            batch = consumer.poll(timeout_ms=BATCH_TIMEOUT_MS, max_records=BATCH_SIZE)
            if not batch:
                continue

            rows = []
            for _, records in batch.items():
                for record in records:
                    row = to_row(record.value)
                    if row:
                        rows.append(row)

            if not rows:
                consumer.commit()
                continue

            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, rows)
            conn.commit()
            consumer.commit()
            log.info("Inserted %d trades", len(rows))


if __name__ == "__main__":
    main()
