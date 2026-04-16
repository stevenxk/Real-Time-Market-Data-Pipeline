import json
import logging
import os
import time

import websocket
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [producer] %(message)s",
)
log = logging.getLogger()

FINNHUB_TOKEN = os.environ["FINNHUB_TOKEN"]
SYMBOLS = [s.strip() for s in os.environ.get("SYMBOLS", "AAPL").split(",") if s.strip()]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
TRADES_TOPIC = os.environ.get("TRADES_TOPIC", "trades.raw")
WS_URL = f"wss://ws.finnhub.io?token={FINNHUB_TOKEN}"


def build_kafka_producer() -> KafkaProducer:
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=50,
                acks="all",
            )
        except NoBrokersAvailable:
            log.warning("Kafka not ready at %s, retrying in 3s", KAFKA_BOOTSTRAP)
            time.sleep(3)


producer = build_kafka_producer()


def on_open(ws):
    log.info("WebSocket connected; subscribing to %s", SYMBOLS)
    for symbol in SYMBOLS:
        ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))


def on_message(ws, raw):
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        log.warning("Non-JSON message: %s", raw[:200])
        return

    if msg.get("type") != "trade":
        log.debug("Ignoring %s", msg.get("type"))
        return

    for t in msg.get("data", []):
        event = {
            "symbol": t.get("s"),
            "price": t.get("p"),
            "volume": t.get("v"),
            "trade_ts_ms": t.get("t"),
            "conditions": t.get("c") or [],
        }
        producer.send(TRADES_TOPIC, key=event["symbol"], value=event)
    producer.flush(timeout=1)


def on_error(ws, err):
    log.error("WebSocket error: %s", err)


def on_close(ws, code, reason):
    log.warning("WebSocket closed (%s %s), will reconnect", code, reason)


def run_forever():
    while True:
        ws = websocket.WebSocketApp(
            WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        ws.run_forever(ping_interval=20, ping_timeout=10)
        log.info("Reconnecting in 5s")
        time.sleep(5)


if __name__ == "__main__":
    run_forever()
