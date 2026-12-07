CREATE TABLE IF NOT EXISTS market_trades (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    sector TEXT NOT NULL,
    price DOUBLE PRECISION NOT NULL CHECK (price > 0),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    exchange TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS trades_time_idx ON market_trades (event_time DESC);
CREATE INDEX IF NOT EXISTS trades_symbol_time_idx ON market_trades (symbol, event_time DESC);

-- No foreign key to raw events: independent Kafka consumer groups can arrive in either order.
CREATE TABLE IF NOT EXISTS market_analytics (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    return_pct DOUBLE PRECISION,
    rolling_avg_price DOUBLE PRECISION NOT NULL,
    baseline_return_mean DOUBLE PRECISION,
    baseline_return_std DOUBLE PRECISION,
    baseline_count INTEGER NOT NULL,
    z_score DOUBLE PRECISION,
    is_anomaly BOOLEAN NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS analytics_history_idx ON market_analytics (symbol, kafka_partition, kafka_offset DESC);
CREATE INDEX IF NOT EXISTS analytics_time_idx ON market_analytics (event_time DESC);
