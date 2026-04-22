# dags/news_ingestion_dag.py
#
# Finnhub Company News → PostgreSQL
#
# Fetches company news from Finnhub API (free tier) and stores to news table.
# Runs hourly to stay current with latest news.
#
# Author: Zhengyang (News Ingestion)
# Updated: April 2026

import sys
import os
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import logging

# Add parent directory to path to import news_ingestion module
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from news_ingestion import NewsStreamingService
from config import Config

logger = logging.getLogger(__name__)


# ================================================================= #
# Config                                                              #
# ================================================================= #

SYMBOLS = ["AAPL", "NVDA", "MSFT", "AMZN"]  # Only North American stocks supported


# ================================================================= #
# Task: Fetch and ingest news                                         #
# ================================================================= #

def task_fetch_news(**context):
    """
    Fetch latest company news from Finnhub for all symbols.
    
    Uses free tier Company News API endpoint.
    Fetches news from past 30 days and stores to PostgreSQL.
    Duplicates are skipped automatically.
    
    Args:
        context: Airflow task context
    
    Returns:
        dict with stats: {articles_received, articles_inserted, articles_skipped}
    """
    try:
        # Load config and initialize service
        config = Config()
        service = NewsStreamingService(config)
        
        # Connect to PostgreSQL
        service.connect_postgres()
        logger.info(f"Fetching news for {len(config.symbols)} symbols...")
        
        # Fetch news for each symbol
        for symbol in config.symbols:
            service.fetch_news_for_symbol(symbol)
        
        # Log stats
        stats = service.stats
        logger.info(
            f"News ingestion complete: "
            f"Received={stats['articles_received']}, "
            f"Inserted={stats['articles_inserted']}, "
            f"Skipped={stats['articles_skipped']}"
        )
        
        # Cleanup
        service.stop()
        
        # Push stats to XCom for monitoring
        context['ti'].xcom_push(key='stats', value=stats)
        
        return stats
        
    except Exception as e:
        logger.error(f"Error fetching news: {e}")
        raise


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
    schedule_interval="@hourly",  # Run every hour
    start_date=days_ago(1),
    catchup=False,
    tags=["news", "finnhub", "postgres"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_news",
        python_callable=task_fetch_news,
        provide_context=True,
    )

    fetch_task
