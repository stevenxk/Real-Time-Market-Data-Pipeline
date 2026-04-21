"""
Real-time trade stream ingestion.
Connect to Finnhub WebSocket API to stream trades and transform it into per-second OHLCV to MongoDB.

Author for this part: Supawich
"""

import websocket
import json
import logging
from datetime import datetime, timezone
from pymongo import MongoClient, errors
from pymongo.errors import DuplicateKeyError
from config import Config
import time
from threading import Thread
from collections import defaultdict


class TradeStreamingService:
    """Service to stream trades from Finnhub and push it to MongoDB."""

    def __init__(self, config: Config):
        """Initialize the service.
        
        Args:
            config: Config object with API keys and MongoDB settings from config.py
        """
        self.config = config
        self.logger = logging.getLogger(__name__)
        self.ws = None
        self.mongo_client = None
        self.db = None
        self.collection = None
        
        # Trade aggregation buffer (by symbol and second)
        # Structure: {symbol: {timestamp_second: [trades]}}
        self.trade_buffer = defaultdict(lambda: defaultdict(list))
        self.flush_thread = None
        
        # Stats for logging
        self.stats = {
            "trades_received": 0,
            "ohlcv_inserted": 0
        }
    
    def connect_mongodb(self):
        """Connect to MongoDB and setup indexes."""
        self.logger.info(f"Connecting to MongoDB: {self.config.mongodb_uri}")
        self.mongo_client = MongoClient(self.config.mongodb_uri)
        self.db = self.mongo_client[self.config.mongodb_db]
        self.collection = self.db[self.config.mongodb_collection]
        self._create_indexes()
    
    def _create_indexes(self):
        """Create MongoDB indexes."""
        self.collection.create_index([("symbol", 1), ("timestamp", -1)])
        self.collection.create_index("symbol")
        self.logger.info("✓ Connected to MongoDB")
    
    def on_message(self, ws, message: str):
        """Handle incoming WebSocket message."""
        try:
            data = json.loads(message)
            if data.get('type') == 'trade':
                for trade in data.get('data', []):
                    self._buffer_and_aggregate_trade(trade)
        except Exception as e:
            self.logger.error(f"Message error: {e}")
    
    def _buffer_and_aggregate_trade(self, trade: dict):
        """Buffer a trade by symbol and second."""
        symbol = trade.get('s')
        price = trade.get('p')
        volume = trade.get('v')
        timestamp_ms = trade.get('t')
        
        # Round to second
        timestamp_second = (timestamp_ms // 1000) * 1000
        
        self.trade_buffer[symbol][timestamp_second].append({
            'price': price,
            'volume': volume
        })
        self.stats["trades_received"] += 1
    
    def _periodic_flush(self):
        """Periodically flush buffered trades every second for all symbols."""
        while True:
            try:
                # Flush all symbols
                for symbol in list(self.trade_buffer.keys()):
                    self._flush_aggregated_trades(symbol)
                
                time.sleep(1.0)
            except Exception as e:
                self.logger.error(f"Flush error: {e}")
    
    def _flush_aggregated_trades(self, symbol: str):
        """Aggregate all buffered trades for a symbol and insert to MongoDB.
        
        Args:
            symbol: Stock symbol
        """
        if symbol not in self.trade_buffer or not self.trade_buffer[symbol]:
            return
        
        # Get all seconds for this symbol
        for timestamp_second in sorted(self.trade_buffer[symbol].keys()):
            trades_in_second = self.trade_buffer[symbol][timestamp_second]
            
            if not trades_in_second:
                continue
            
            # Aggregate to OHLCV
            prices = [t['price'] for t in trades_in_second]
            volumes = [t['volume'] for t in trades_in_second]
            
            ohlcv_doc = {
                "symbol": symbol,
                "timestamp": timestamp_second,  # Unix timestamp in milliseconds (rounded to second)
                "open": prices[0],
                "high": max(prices),
                "low": min(prices),
                "close": prices[-1],
                "volume": sum(volumes),
                "trade_count": len(trades_in_second),
                "ingested_at": datetime.now(timezone.utc),
                "source": "finnhub_websocket"
            }
            
            # Insert the aggregated record
            self._insert_ohlcv(ohlcv_doc)
        
        # Clear the buffer for this symbol
        self.trade_buffer[symbol].clear()
    
    def _insert_ohlcv(self, ohlcv_doc: dict):
        """Insert aggregated OHLCV record into MongoDB."""
        try:
            self.collection.insert_one(ohlcv_doc)
            self.stats["ohlcv_inserted"] += 1
            
            if self.stats["ohlcv_inserted"] % 100 == 0:
                self.logger.info(
                    f"Inserted {self.stats['ohlcv_inserted']} OHLCV records "
                    f"({self.stats['trades_received']} trades aggregated)"
                )
        except DuplicateKeyError:
            pass
        except Exception as e:
            self.logger.error(f"Insert error: {e}")
    
    
    def on_open(self, ws):
        """Subscribe to symbols on connection."""
        self.logger.info(f"✓ Connected, subscribed to {len(self.config.symbols)} symbols")
        for symbol in self.config.symbols:
            ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))
    
    def start(self):
        """Start the WebSocket connection and begin streaming trades."""
        if not self.collection:
            self.connect_mongodb()
        
        # Start the periodic flush thread (flushes every second)
        self.flush_thread = Thread(target=self._periodic_flush, daemon=True)
        self.flush_thread.start()
        self.logger.info("✓ Connected, streaming trades...")
        
        # Connect to WebSocket
        self.ws = websocket.WebSocketApp(
            self.config.get_websocket_url(),
            on_message=self.on_message,
            on_open=self.on_open
        )
        self.ws.run_forever()


def main():
    """Main entry point for the service."""
    config = Config()
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    service = TradeStreamingService(config)
    service.start()


if __name__ == "__main__":
    main()
