# dags/news_ingestion_dag.py
#
# Finnhub Company News → PostgreSQL
#
# Fetches company news from Finnhub API (free tier) and stores to news table.
# Runs hourly to stay current with latest news.
#
# Author: Zhengyang (News Ingestion)
# Updated: April 2026

import finnhub
import psycopg2
import os
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from dotenv import load_dotenv
import logging
import json

logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY_NEWS")
POSTGRES_URI = os.getenv("POSTGRES_URI", "postgresql://user:password@localhost:5432/trading_news_db")
SYMBOLS = ["AAPL", "NVDA", "MSFT", "AMZN"]


# ================================================================= #
# Task: Fetch and ingest news                                         #
# ================================================================= #

def fetch_and_insert_news(**context):
    """
    Fetch latest company news from Finnhub REST API and insert to PostgreSQL.
    
    Uses free tier Company News endpoint.
    Fetches news from past 30 days, skips duplicates.
    """
    finnhub_client = finnhub.Client(api_key=FINNHUB_API_KEY)
    conn = psycopg2.connect(POSTGRES_URI)
    cursor = conn.cursor()
    
    # Create table if not exists
    cursor.execute("""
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
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_news_symbol ON news(symbol)
    """)
    conn.commit()
    
    stats = {"received": 0, "inserted": 0, "skipped": 0}
    
    try:
        to_date = datetime.now().strftime("%Y-%m-%d")
        from_date = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
        
        for symbol in SYMBOLS:
            logger.info(f"Fetching news for {symbol} from {from_date} to {to_date}")
            
            articles = finnhub_client.company_news(symbol, _from=from_date, to=to_date)
            
            if not articles:
                logger.info(f"No news found for {symbol}")
                continue
            
            logger.info(f"Got {len(articles)} articles for {symbol}")
            
            for article in articles:
                stats["received"] += 1
                
                headline = article.get('headline')
                source = article.get('source')
                url = article.get('url')
                datetime_unix = article.get('datetime')
                timestamp = datetime.fromtimestamp(datetime_unix, tz=timezone.utc)
                
                try:
                    cursor.execute(
                        """INSERT INTO news (symbol, headline, source, url, timestamp) 
                           VALUES (%s, %s, %s, %s, %s)
                           ON CONFLICT (symbol, headline, timestamp) DO NOTHING""",
                        (symbol, headline, source, url, timestamp)
                    )
                    conn.commit()
                    
                    if cursor.rowcount > 0:
                        stats["inserted"] += 1
                    else:
                        stats["skipped"] += 1
                        
                except Exception as e:
                    logger.error(f"Insert error: {e}")
                    conn.rollback()
        
        logger.info(
            f"News fetch complete: "
            f"Received={stats['received']}, Inserted={stats['inserted']}, Skipped={stats['skipped']}"
        )
        
        context['ti'].xcom_push(key='stats', value=stats)
        return stats
        
    except Exception as e:
        logger.error(f"Error fetching news: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


# ================================================================= #
# DAG Definition                                                      #
# ================================================================= #

with DAG(
    dag_id="news_ingestion",
    default_args={
        "owner": "Zhengyang",
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "email_on_failure": False,
    },
    description="Fetch Finnhub company news → PostgreSQL news table",
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    tags=["news", "finnhub", "postgres"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_news",
        python_callable=fetch_and_insert_news,
        provide_context=True,
    )

    fetch_task
