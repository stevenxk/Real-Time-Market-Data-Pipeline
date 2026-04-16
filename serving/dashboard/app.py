import os

import psycopg
from flask import Flask, render_template

app = Flask(__name__)

PG_DSN = (
    f"host={os.environ['PGHOST']} "
    f"user={os.environ['PGUSER']} "
    f"password={os.environ['PGPASSWORD']} "
    f"dbname={os.environ['PGDATABASE']}"
)


def query(sql: str, params: tuple = ()) -> list[dict]:
    with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [c.name for c in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


@app.route("/")
def index():
    summary = query(
        """
        SELECT symbol,
               price,
               volume,
               trade_ts,
               ingested_at
        FROM latest_per_symbol
        ORDER BY symbol
        """
    )
    recent = query(
        """
        SELECT symbol, price, volume, trade_ts
        FROM trades_raw
        ORDER BY id DESC
        LIMIT 50
        """
    )
    totals = query(
        """
        SELECT symbol, COUNT(*) AS n
        FROM trades_raw
        GROUP BY symbol
        ORDER BY n DESC
        """
    )
    return render_template(
        "index.html",
        summary=summary,
        recent=recent,
        totals=totals,
    )


@app.route("/healthz")
def healthz():
    return {"ok": True}


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
