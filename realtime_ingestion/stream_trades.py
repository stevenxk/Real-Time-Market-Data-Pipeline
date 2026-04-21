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
        try:
            self.logger.info(f"Connecting to MongoDB: {self.config.mongodb_uri}")
            self.mongo_client = MongoClient(self.config.mongodb_uri, serverSelectionTimeoutMS=5000)
            
            # Test connection
            self.mongo_client.admin.command('ping')
            self.logger.info("✓ Connected to MongoDB")
            
            self.db = self.mongo_client[self.config.mongodb_db]
            self.collection = self.db[self.config.mongodb_collection]
            
            # Create indexes for efficient querying
            self._create_indexes()
            
        except Exception as e:
            self.logger.error(f"Failed to connect to MongoDB: {e}")
            raise
    
    def _create_indexes(self):
        """Create MongoDB indexes for optimal query performance."""
        try:
            # Index for time-series queries (symbol + timestamp)
            self.collection.create_index([("symbol", 1), ("timestamp", -1)])
            
            # Index for symbol lookups
            self.collection.create_index("symbol")
            
            # Index for ingestion tracking
            self.collection.create_index("ingested_at")
            
            self.logger.info("✓ MongoDB indexes created")
        except Exception as e:
            self.logger.warning(f"Index creation warning: {e}")
    
    def on_message(self, ws, message: str):
        """Handle incoming WebSocket message.
        
        Args:
            ws: WebSocket connection object
            message: JSON message string from Finnhub
        """
        try:
            data = json.loads(message)
            
            # Handle subscription confirmations
            if data.get('type') == 'subscription':
                symbol = data.get('symbol')
                status = data.get('status')
                self.logger.info(f"Subscription confirmation: {symbol} - {status}")
                return
            
            # Handle trade messages
            if data.get('type') == 'trade':
                trades = data.get('data', [])
                for trade in trades:
                    self._buffer_and_aggregate_trade(trade)
            
        except json.JSONDecodeError as e:
            self.logger.error(f"Failed to parse message JSON: {e}")
            self.stats["errors"] += 1
        except Exception as e:
            self.logger.error(f"Error processing message: {e}")
            self.stats["errors"] += 1
    
    def _buffer_and_aggregate_trade(self, trade: dict):
        """Buffer a trade. Periodic flusher will aggregate to per-second OHLCV.
        
        Args:
            trade: Trade data dictionary from Finnhub
        """
        self.stats["trades_received"] += 1
        
        try:
            symbol = trade.get('s')
            price = trade.get('p')
            volume = trade.get('v')
            timestamp_ms = trade.get('t')  # Finnhub timestamp in milliseconds
            
            # Convert to seconds (aggregate by second)
            timestamp_second = (timestamp_ms // 1000) * 1000  # Round to second
            
            # Just buffer the trade - let periodic flusher handle aggregation
            self.trade_buffer[symbol][timestamp_second].append({
                'price': price,
                'volume': volume,
                'timestamp_ms': timestamp_ms
            })
            
        except Exception as e:
            self.logger.error(f"Failed to buffer trade: {e}")
            self.stats["errors"] += 1
    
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
        """Insert aggregated OHLCV record into MongoDB.
        
        Args:
            ohlcv_doc: Aggregated OHLCV document
        """
        try:
            self.collection.insert_one(ohlcv_doc)
            self.stats["ohlcv_inserted"] += 1
            
            # Log every 100 OHLCV records
            if self.stats["ohlcv_inserted"] % 100 == 0:
                self.logger.info(
                    f"Inserted {self.stats['ohlcv_inserted']} OHLCV records "
                    f"({self.stats['trades_received']} trades aggregated)"
                )
            
        except DuplicateKeyError:
            self.stats["duplicates_skipped"] += 1
        except Exception as e:
            self.logger.error(f"Failed to insert OHLCV: {e}")
            self.stats["errors"] += 1
    
    def on_error(self, ws, error):
        """Handle WebSocket errors.
        
        Args:
            ws: WebSocket connection object
            error: Error message
        """
        self.logger.error(f"WebSocket error: {error}")
        self.stats["errors"] += 1
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle WebSocket close event.
        
        Args:
            ws: WebSocket connection object
            close_status_code: Close status code
            close_msg: Close message
        """
        self.logger.warning(f"WebSocket closed: {close_status_code} - {close_msg}")
    
    def on_open(self, ws):
        """Handle WebSocket open event - subscribe to symbols.
        
        Args:
            ws: WebSocket connection object
        """
        self.logger.info("✓ WebSocket connection established")
        
        # Subscribe to each symbol
        for symbol in self.config.symbols:
            try:
                subscribe_msg = json.dumps({"type": "subscribe", "symbol": symbol})
                ws.send(subscribe_msg)
                self.logger.info(f"Subscribed to: {symbol}")
            except Exception as e:
                self.logger.error(f"Failed to subscribe to {symbol}: {e}")
    
    def start(self):
        """Start the WebSocket connection and begin streaming trades."""
        try:
            self.logger.info("Starting trade streaming service...")
            
            if not self.collection:
                self.connect_mongodb()
            
            # Start the periodic flush thread (flushes every second)
            self.flush_thread = Thread(target=self._periodic_flush, daemon=True)
            self.flush_thread.start()
            self.logger.info("✓ Periodic flush thread started (1-second interval)")
            
            ws_url = self.config.get_websocket_url()
            self.logger.info(f"Connecting to {self.config.finnhub_ws_url}")
            
            self.ws = websocket.WebSocketApp(
                ws_url,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close
            )
            
            self.ws.on_open = self.on_open
            
            self.logger.info(f"Watching {len(self.config.symbols)} symbols: {', '.join(self.config.symbols[:5])}...")
            self.logger.info("Aggregating trades to per-second OHLCV format (timer-based)")
            self.ws.run_forever()
            
        except Exception as e:
            self.logger.error(f"Failed to start service: {e}")
            raise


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
