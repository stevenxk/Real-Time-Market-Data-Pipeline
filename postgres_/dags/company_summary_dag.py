import os, sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
sys.path.insert(0, os.path.dirname(__file__))
from config import PG_CONN


def build_company_summary(**context):
    import psycopg2

    conn = psycopg2.connect(**PG_CONN)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO company_summary
                (symbol, summary_time, last_price,
                 news_count_24h, avg_price_move, max_price_move,
                 avg_volume_change, anomaly_count_4h)
            SELECT
                b.symbol,
                NOW(),
                (ARRAY_AGG(b.close ORDER BY b.window_start DESC))[1],

                (SELECT COUNT(*) FROM news n
                 WHERE n.symbol = b.symbol
                   AND n.timestamp > NOW() - INTERVAL '24 hours'),

                (SELECT ROUND(AVG(nr.price_change_pct), 2)
                 FROM news_reactions nr
                 WHERE nr.symbol = b.symbol
                   AND nr.published_at > NOW() - INTERVAL '24 hours'),

                (SELECT ROUND(MAX(ABS(nr.price_change_pct)), 2)
                 FROM news_reactions nr
                 WHERE nr.symbol = b.symbol
                   AND nr.published_at > NOW() - INTERVAL '24 hours'),

                (SELECT ROUND(AVG(nr.volume_change_pct), 2)
                 FROM news_reactions nr
                 WHERE nr.symbol = b.symbol
                   AND nr.published_at > NOW() - INTERVAL '24 hours'),

                (SELECT COUNT(*) FROM anomaly_alerts a
                 WHERE a.symbol = b.symbol
                   AND a.detected_at > NOW() - INTERVAL '4 hours')

            FROM trade_bars_1m b
            WHERE b.window_start > NOW() - INTERVAL '1 hour'
            GROUP BY b.symbol
            ON CONFLICT (symbol, summary_time) DO NOTHING
        """)
        print(f"Company summary: {cur.rowcount} rows inserted")
    conn.commit()
    conn.close()


with DAG(
    dag_id="company_summary",
    default_args={"owner": "kye", "retries": 2, "retry_delay": timedelta(minutes=1)},
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["analytics", "summary"],
) as dag:

    PythonOperator(task_id="build_company_summary", python_callable=build_company_summary)
