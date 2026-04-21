# dags/event_windowing_dag.py
#
# Covers requirement #1 (news-to-market reaction) and #2 (event-centered windows)
# Reads from Zhanyang's "news" table + our "trade_bars_1m"
# Task 1: build pre/post windows around each news article
# Task 2: compute price_change_pct and volume_change_pct
# Runs every 5 minutes

import os, sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(__file__))
from config import PG_CONN, PRE_WINDOW_MIN, POST_WINDOW_MIN


def build_event_windows(**context):
    import psycopg2

    conn = psycopg2.connect(**PG_CONN)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO news_event_windows
                (news_id, symbol, headline, published_at,
                 phase, avg_price, total_volume, bar_count)
            SELECT
                n.id,
                n.symbol,
                n.headline,
                n.timestamp,
                CASE WHEN b.window_start < n.timestamp
                     THEN 'pre' ELSE 'post'
                END AS phase,
                AVG(b.vwap),
                SUM(b.total_volume),
                COUNT(*)
            FROM news n
            JOIN trade_bars_1m b
                ON  b.symbol = n.symbol
                AND b.window_start >= n.timestamp - INTERVAL '%s minutes'
                AND b.window_start <  n.timestamp + INTERVAL '%s minutes'
            WHERE NOT EXISTS (
                SELECT 1 FROM news_event_windows ew
                WHERE ew.news_id = n.id
            )
            GROUP BY
                n.id, n.symbol, n.headline, n.timestamp,
                CASE WHEN b.window_start < n.timestamp
                     THEN 'pre' ELSE 'post' END
            HAVING COUNT(*) > 0
            ON CONFLICT (news_id, phase) DO NOTHING
        """, (PRE_WINDOW_MIN, POST_WINDOW_MIN))
        print(f"Event windows: {cur.rowcount} rows inserted")
    conn.commit()
    conn.close()


def compute_reactions(**context):
    import psycopg2

    conn = psycopg2.connect(**PG_CONN)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO news_reactions
                (news_id, symbol, headline, published_at,
                 pre_avg_price, pre_volume, post_avg_price, post_volume,
                 price_change_pct, volume_change_pct)
            SELECT
                pre.news_id,
                pre.symbol,
                pre.headline,
                pre.published_at,
                pre.avg_price,
                pre.total_volume,
                post.avg_price,
                post.total_volume,
                CASE WHEN pre.avg_price > 0
                    THEN ROUND(((post.avg_price - pre.avg_price)
                          / pre.avg_price) * 100, 4)
                END,
                CASE WHEN pre.total_volume > 0
                    THEN ROUND(((post.total_volume - pre.total_volume)::NUMERIC
                          / pre.total_volume) * 100, 4)
                END
            FROM news_event_windows pre
            JOIN news_event_windows post
                ON  pre.news_id = post.news_id
                AND pre.phase = 'pre'
                AND post.phase = 'post'
            WHERE NOT EXISTS (
                SELECT 1 FROM news_reactions nr
                WHERE nr.news_id = pre.news_id
            )
            ON CONFLICT (news_id) DO NOTHING
        """)
        print(f"Reactions: {cur.rowcount} rows inserted")
    conn.commit()
    conn.close()


with DAG(
    dag_id="event_windowing",
    default_args={"owner": "kye", "retries": 2, "retry_delay": timedelta(minutes=1)},
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["transform", "events"],
) as dag:

    t1 = PythonOperator(task_id="build_event_windows", python_callable=build_event_windows)
    t2 = PythonOperator(task_id="compute_reactions",    python_callable=compute_reactions)

    t1 >> t2
