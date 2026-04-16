CREATE TABLE IF NOT EXISTS trades_raw (
    id          BIGSERIAL PRIMARY KEY,
    symbol      TEXT         NOT NULL,
    price       NUMERIC(18,6) NOT NULL,
    volume      NUMERIC(18,6) NOT NULL,
    trade_ts    TIMESTAMPTZ  NOT NULL,
    conditions  TEXT[],
    ingested_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_trades_symbol_ts
    ON trades_raw (symbol, trade_ts DESC);

CREATE INDEX IF NOT EXISTS idx_trades_ingested
    ON trades_raw (ingested_at DESC);

CREATE OR REPLACE VIEW latest_per_symbol AS
SELECT DISTINCT ON (symbol)
    symbol, price, volume, trade_ts, ingested_at
FROM trades_raw
ORDER BY symbol, trade_ts DESC;
