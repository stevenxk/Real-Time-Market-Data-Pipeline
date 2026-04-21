# scripts/test_connection.py

import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))


def test_postgres():
    import psycopg2
    conn_params = {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": int(os.environ.get("POSTGRES_PORT", 5432)),
        "dbname": os.environ.get("POSTGRES_DB", "marketdb"),
        "user": os.environ.get("POSTGRES_USER", "pipeline"),
        "password": os.environ.get("POSTGRES_PASSWORD", "pipeline"),
    }

    print("=== PostgreSQL ===")
    try:
        conn = psycopg2.connect(**conn_params)
        print(f"Connected to {conn_params['host']}:{conn_params['port']}")
    except Exception as e:
        print(f"FAILED: {e}")
        return False

    cur = conn.cursor()

    # Zhanyang's table
    print("\n  Zhanyang's table:")
    for t in ["news"]:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {t}")
            print(f"    {t:<25} {cur.fetchone()[0]:>6} rows")
        except Exception as e:
            print(f"    {t:<25} NOT FOUND (Zhanyang hasn't created it yet)")
            conn.rollback()

    # our tables
    print("\n  Kye's tables:")
    for t in ["trade_bars_1m", "news_event_windows",
              "news_reactions", "anomaly_alerts", "company_summary"]:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {t}")
            print(f"    {t:<25} {cur.fetchone()[0]:>6} rows")
        except Exception as e:
            print(f"    {t:<25} NOT FOUND (run init.sql first)")
            conn.rollback()

    conn.close()
    return True


def test_mongo():
    print("\n=== MongoDB (Jack's trade data) ===")
    try:
        from pymongo import MongoClient
        uri = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.server_info()
        print(f"Connected to {uri}")
        db = client["trading_data"]
        count = db["trades"].count_documents({})
        print(f"    trades: {count} docs")
        client.close()
        return True
    except Exception as e:
        print(f"Not available: {e}")
        return False


if __name__ == "__main__":
    pg = test_postgres()
    mg = test_mongo()
    print(f"\nPostgres: {'OK' if pg else 'FAIL'}")
    print(f"MongoDB:  {'OK' if mg else 'N/A'}")
