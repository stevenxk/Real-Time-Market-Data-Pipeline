import os, sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
sys.path.insert(0, os.path.dirname(__file__))
from config import PG_CONN, Z_SCORE_THRESHOLD, BASELINE_HOURS


def detect_anomalies(**context):
    import psycopg2

    conn = psycopg2.connect(**PG_CONN)
    with conn.cursor() as cur:
        cur.execute("""
            WITH baseline AS (
                SELECT
                    symbol,
                    AVG(total_volume)    AS avg_vol,
                    STDDEV(total_volume) AS std_vol
                FROM trade_bars_1m
                WHERE window_start >= NOW() - INTERVAL '%s hours'
                GROUP BY symbol
                HAVING STDDEV(total_volume) > 0 AND COUNT(*) >= 10
            )
            INSERT INTO anomaly_alerts
                (news_id, symbol, headline, published_at,
                 post_volume, baseline_avg_volume, baseline_std_volume,
                 z_score, detected_at)
            SELECT
                ew.news_id,
                ew.symbol,
                ew.headline,
                ew.published_at,
                ew.total_volume,
                ROUND(bl.avg_vol, 2),
                ROUND(bl.std_vol, 2),
                ROUND((ew.total_volume - bl.avg_vol) / bl.std_vol, 4),
                NOW()
            FROM news_event_windows ew
            JOIN baseline bl ON ew.symbol = bl.symbol
            WHERE ew.phase = 'post'
              AND (ew.total_volume - bl.avg_vol) / bl.std_vol > %s
              AND NOT EXISTS (
                  SELECT 1 FROM anomaly_alerts a
                  WHERE a.news_id = ew.news_id
              )
        """, (BASELINE_HOURS, Z_SCORE_THRESHOLD))
        print(f"Anomalies: {cur.rowcount} new alerts")
    conn.commit()
    conn.close()


with DAG(
    dag_id="anomaly_detection",
    default_args={"owner": "kye", "retries": 2, "retry_delay": timedelta(minutes=1)},
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["analytics", "anomaly"],
) as dag:

    PythonOperator(task_id="detect_anomalies", python_callable=detect_anomalies)
