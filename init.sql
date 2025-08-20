-- Create table for stock prices in the Postgres DB
CREATE TABLE IF NOT EXISTS stock_prices (
    symbol TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    open NUMERIC,
    high NUMERIC,
    low NUMERIC,
    close NUMERIC,
    volume BIGINT,
    PRIMARY KEY (symbol, ts)
);
