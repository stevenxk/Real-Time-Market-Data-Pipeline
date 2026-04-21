# scripts/test_connection.py

import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))


def test_postgres():
    import psycopg2
    # uses Zhanyang's database so we can JOIN his news table
    conn_params = {
        "host":     os.environ.get("POSTGRES_HOST", "localhost"),
        "port":     int(os.environ.get("POSTGRES_PORT", 5432)),
        "dbname":   os.environ.get("POSTGRES_DB", "news"),
        "user":     os.environ.get("POSTGRES_USER", "postgres"),
        "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
    }

    print("=== PostgreSQL ===")
    try:
        conn = psycopg2.connect(**conn_params)
        print(f"Connected to {conn_params['host']}:{conn_params['port']} db={conn_params['dbname']}")
    except Exception as e:
        print(f"FAILED: {e}")
        return False

    cur = conn.cursor()

    print("\n  News's table:")
    for t in ["news"]:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {t}")
            print(f"    {t:<25} {cur.fetchone()[0]:>6} rows")
        except:
            print(f"    {t:<25} NOT FOUND")
            conn.rollback()

    print("\n  add to tables:")
    for t in ["trade_bars_1m", "news_event_windows",
              "news_reactions", "anomaly_alerts", "company_summary"]:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {t}")
            print(f"    {t:<25} {cur.fetchone()[0]:>6} rows")
        except:
            print(f"    {t:<25} NOT FOUND (run init.sql)")
            conn.rollback()

    conn.close()
    return True


def test_mongo():
    print("\n=== MongoDB (trade data) ===")
    try:
        from pymongo import MongoClient
        # check .env for actual password
        uri = os.environ.get("MONGO_URI", "mongodb://admin:adminpassword@localhost:27017")
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.server_info()
        print(f"Connected")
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
