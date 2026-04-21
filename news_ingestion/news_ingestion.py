"""
Real-time news ingestion from Finnhub WebSocket API.
Stores news data to PostgreSQL.
"""

import websocket
import json
import logging
from datetime import datetime, timezone
import psycopg2
from config import Config
from threading import Thread


class NewsStreamingService:
    """Stream news from Finnhub and store to PostgreSQL."""

    def __init__(self, config: Config):
        self.config = config
        self.logger = logging.getLogger(__name__)
        self.ws = None
        self.conn = None
        self.cursor = None
        self.stats = {
            "articles_received": 0,
            "articles_inserted": 0
        }

    def connect_postgres(self):
        """Connect to PostgreSQL and create table if needed."""
        self.logger.info(f"Connecting to PostgreSQL: {self.config.postgres_uri}")
        self.conn = psycopg2.connect(self.config.postgres_uri)
        self.cursor = self.conn.cursor()
        
        # Create table if not exists
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS news (
                id SERIAL PRIMARY KEY,
                symbol VARCHAR(20),
                headline TEXT,
                source VARCHAR(100),
                url TEXT,
                timestamp TIMESTAMP,
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Create index on symbol
        self.cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_news_symbol ON news(symbol)
        """)
        self.conn.commit()
        self.logger.info("✓ Connected to PostgreSQL")

    def on_message(self, ws, message: str):
        """Handle incoming WebSocket message."""
        try:
            data = json.loads(message)
            if data.get('type') == 'news':
                for article in data.get('data', []):
                    self._insert_article(article)
        except Exception as e:
            self.logger.error(f"Message error: {e}")

    def _insert_article(self, article: dict):
        """Insert article into PostgreSQL."""
        try:
            symbol = article.get('symbol')
            headline = article.get('headline')
            source = article.get('source')
            url = article.get('url')
            timestamp = datetime.fromtimestamp(article.get('datetime', 0), tz=timezone.utc)

            self.cursor.execute(
                """INSERT INTO news (symbol, headline, source, url, timestamp) 
                   VALUES (%s, %s, %s, %s, %s)""",
                (symbol, headline, source, url, timestamp)
            )
            self.conn.commit()
            self.stats["articles_inserted"] += 1

            # Log every 10 articles
            if self.stats["articles_inserted"] % 10 == 0:
                self.logger.info(f"Inserted {self.stats['articles_inserted']} articles")

        except Exception as e:
            self.logger.error(f"Insert error: {e}")
            self.conn.rollback()

    def on_open(self, ws):
        """Subscribe to news for symbols on connection."""
        self.logger.info(f"✓ Connected, subscribed to {len(self.config.symbols)} symbols")
        for symbol in self.config.symbols:
            ws.send(json.dumps({"type": "subscribe-news", "symbol": symbol}))

    def start(self):
        """Start the WebSocket connection."""
        self.connect_postgres()

        self.logger.info("✓ Starting news streaming...")

        # Connect to WebSocket
        self.ws = websocket.WebSocketApp(
            self.config.get_websocket_url(),
            on_message=self.on_message,
            on_open=self.on_open
        )
        self.ws.run_forever()

    def stop(self):
        """Stop and cleanup."""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
        if self.ws:
            self.ws.close()


def main():
    """Main entry point."""
    config = Config()

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    service = NewsStreamingService(config)
    service.start()


if __name__ == "__main__":
    main()
