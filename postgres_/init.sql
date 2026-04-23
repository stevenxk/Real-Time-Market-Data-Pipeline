CREATE TABLE IF NOT EXISTS trade_bars_1m (
    symbol       VARCHAR(20)    NOT NULL,
    window_start TIMESTAMPTZ    NOT NULL,
    window_end   TIMESTAMPTZ    NOT NULL,
    open         NUMERIC(12,4),
    high         NUMERIC(12,4),
    low          NUMERIC(12,4),
    close        NUMERIC(12,4),
    vwap         NUMERIC(12,4),          -- volume-weighted avg price
    total_volume BIGINT,
    trade_count  INTEGER,
PRIMARY KEY (symbol, window_start)
);
CREATE INDEX IF NOT EXISTS idx_bars_symbol_time
ON trade_bars_1m (symbol, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_bars_time
ON trade_bars_1m (window_start DESC);

CREATE TABLE IF NOT EXISTS news_event_windows (
    id           SERIAL,
    news_id      INTEGER       NOT NULL,   -- FK to news.id
    symbol       VARCHAR(20)   NOT NULL,
    headline     TEXT,
    published_at TIMESTAMP     NOT NULL,
    phase        VARCHAR(4)    NOT NULL,   -- 'pre' or 'post'
    avg_price    NUMERIC(12,4),
    total_volume BIGINT,
    bar_count    INTEGER,
CONSTRAINT uq_event_window UNIQUE (news_id, phase)
);
CREATE INDEX IF NOT EXISTS idx_ew_news_id ON news_event_windows (news_id);
CREATE INDEX IF NOT EXISTS idx_ew_symbol  ON news_event_windows (symbol, published_at DESC);


CREATE TABLE IF NOT EXISTS news_reactions (
    news_id           INTEGER PRIMARY KEY,  -- one reaction per news article
    symbol            VARCHAR(20)  NOT NULL,
    headline          TEXT,
    published_at      TIMESTAMP,
    pre_avg_price     NUMERIC(12,4),
    pre_volume        BIGINT,
    post_avg_price    NUMERIC(12,4),
    post_volume       BIGINT,
    price_change_pct  NUMERIC(8,4),
    volume_change_pct NUMERIC(8,4),
    created_at        TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_reactions_symbol
ON news_reactions (symbol, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_reactions_time
ON news_reactions (published_at DESC);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
    id                  SERIAL PRIMARY KEY,
    news_id             INTEGER,            -- FK to news.id
    symbol              VARCHAR(20)  NOT NULL,
    headline            TEXT,
    published_at        TIMESTAMP,
    post_volume         BIGINT,
    baseline_avg_volume NUMERIC(14,2),
    baseline_std_volume NUMERIC(14,2),
    z_score             NUMERIC(8,4),
    detected_at         TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_anomaly_symbol
ON anomaly_alerts (symbol, detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomaly_zscore
ON anomaly_alerts (z_score DESC);


CREATE TABLE IF NOT EXISTS company_summary (
    symbol            VARCHAR(20)  NOT NULL,
    summary_time      TIMESTAMPTZ  NOT NULL,
    last_price        NUMERIC(12,4),
    news_count_24h    INTEGER,
    avg_price_move    NUMERIC(8,4),
    max_price_move    NUMERIC(8,4),
    avg_volume_change NUMERIC(8,4),
    anomaly_count_4h  INTEGER,
PRIMARY KEY (symbol, summary_time)
);
CREATE INDEX IF NOT EXISTS idx_summary_time ON company_summary (summary_time DESC);
