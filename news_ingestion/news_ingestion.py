"""
Company news ingestion from Finnhub REST API.
Polls company news endpoint periodically and stores to PostgreSQL.
Uses free tier Company News API instead of premium WebSocket.
"""

import finnhub
import logging
from datetime import datetime, timezone, timedelta
import psycopg2
from config import Config
import time


class NewsStreamingService:
    """Poll company news from Finnhub and store to PostgreSQL."""

    def __init__(self, config: Config):
        self.config = config
        self.logger = logging.getLogger(__name__)
        self.conn = None
        self.cursor = None
        
        # Initialize Finnhub client
        self.finnhub_client = finnhub.Client(api_key=config.finnhub_api_key)
        
        self.stats = {
            "articles_received": 0,
            "articles_inserted": 0,
            "articles_skipped": 0  # duplicates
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
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(symbol, headline, timestamp)
            )
        """)
        # Create index on symbol
        self.cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_news_symbol ON news(symbol)
        """)
        self.conn.commit()
        self.logger.info("✓ Connected to PostgreSQL")

    def _insert_article(self, symbol: str, article: dict):
        """Insert article into PostgreSQL, skip if duplicate."""
        try:
            headline = article.get('headline')
            source = article.get('source')
            url = article.get('url')
            datetime_unix = article.get('datetime')
            timestamp = datetime.fromtimestamp(datetime_unix, tz=timezone.utc)

            self.cursor.execute(
                """INSERT INTO news (symbol, headline, source, url, timestamp) 
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (symbol, headline, timestamp) DO NOTHING""",
                (symbol, headline, source, url, timestamp)
            )
            self.conn.commit()
            
            # Check if row was inserted
            if self.cursor.rowcount > 0:
                self.stats["articles_inserted"] += 1
                # Log every 10 articles
                if self.stats["articles_inserted"] % 10 == 0:
                    self.logger.info(f"Inserted {self.stats['articles_inserted']} articles total")
            else:
                self.stats["articles_skipped"] += 1

        except Exception as e:
            self.logger.error(f"Insert error for {symbol}: {e}")
            self.conn.rollback()

    def fetch_news_for_symbol(self, symbol: str):
        """Fetch news for a single symbol from past 30 days."""
        try:
            to_date = datetime.now().strftime("%Y-%m-%d")
            from_date = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
            
            self.logger.info(f"Fetching news for {symbol} from {from_date} to {to_date}")
            
            articles = self.finnhub_client.company_news(
                symbol, 
                _from=from_date, 
                to=to_date
            )
            
            if not articles:
                self.logger.info(f"No news found for {symbol}")
                return
            
            self.logger.info(f"Got {len(articles)} articles for {symbol}")
            
            for article in articles:
                self.stats["articles_received"] += 1
                self._insert_article(symbol, article)
                
        except Exception as e:
            self.logger.error(f"Error fetching news for {symbol}: {e}")

    def start(self):
        """Fetch news from all symbols (single run for Airflow DAG)."""
        self.connect_postgres()
        self.logger.info(f"✓ Fetching news for {len(self.config.symbols)} symbols...")
        
        try:
            for symbol in self.config.symbols:
                self.fetch_news_for_symbol(symbol)
                time.sleep(2)  # Small delay between API calls
            
            self.logger.info(
                f"News fetch complete. Inserted: {self.stats['articles_inserted']}, "
                f"Skipped: {self.stats['articles_skipped']}"
            )
                
        except Exception as e:
            self.logger.error(f"Error fetching news: {e}")
            raise

    def stop(self):
        """Stop and cleanup."""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()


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
