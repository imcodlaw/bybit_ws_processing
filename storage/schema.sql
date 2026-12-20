-- Exchange-neutral market data schema (TimescaleDB).
-- Idempotent: safe to run again.
--
--   trades      raw trades, kept 3 hours (retention policy), source for trades_1m
--   trades_1m   1-minute bars built from trades (or from exchange archives after a gap), kept forever
--   klines      exchange-provided closed candles, kept forever
--   ingest_gaps every detected hole in the data and what happened to it

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ---------------------------------------------------------------- trades
CREATE TABLE IF NOT EXISTS trades (
    exchange     text             NOT NULL,              -- 'bybit', 'binance', ...
    market       text             NOT NULL,              -- 'spot' | 'perp'
    symbol       text             NOT NULL,              -- exchange-native symbol, e.g. BTCUSDT
    trade_id     text             NOT NULL,
    event_ts     timestamptz      NOT NULL,              -- exchange trade time
    received_ts  timestamptz      NOT NULL,              -- when we received it
    price        double precision NOT NULL,
    qty          double precision NOT NULL,              -- base-asset quantity
    side         text             NOT NULL,              -- taker side: 'buy' | 'sell'
    source       text             NOT NULL,              -- 'ws' | 'rest'
    UNIQUE (exchange, market, symbol, trade_id, event_ts)
);
SELECT create_hypertable('trades', by_range('event_ts', INTERVAL '1 hour'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS trades_stream_ts_idx ON trades (exchange, market, symbol, event_ts DESC);
-- Retention drops whole 1-hour chunks once they are entirely older than 3 hours,
-- so between 3 and 4 hours of raw trades are kept.
SELECT add_retention_policy('trades', drop_after => INTERVAL '3 hours',
                            schedule_interval => INTERVAL '15 minutes', if_not_exists => TRUE);

-- ---------------------------------------------------------------- trades_1m
CREATE TABLE IF NOT EXISTS trades_1m (
    exchange                 text             NOT NULL,
    market                   text             NOT NULL,
    symbol                   text             NOT NULL,
    bucket                   timestamptz      NOT NULL,  -- minute start
    open                     double precision NOT NULL,
    high                     double precision NOT NULL,
    low                      double precision NOT NULL,
    close                    double precision NOT NULL,
    volume                   double precision NOT NULL,  -- base
    quote_volume             double precision NOT NULL,
    taker_buy_volume         double precision NOT NULL,
    taker_buy_quote_volume   double precision NOT NULL,
    taker_sell_volume        double precision NOT NULL,  -- taker sell = "buyer is maker"
    taker_sell_quote_volume  double precision NOT NULL,
    trade_count              bigint           NOT NULL,
    source                   text             NOT NULL,  -- 'live' | 'archive' | 'legacy'
    updated_at               timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, market, symbol, bucket)
);
SELECT create_hypertable('trades_1m', by_range('bucket', INTERVAL '30 days'), if_not_exists => TRUE);
DO $$ BEGIN
    IF NOT (SELECT compression_enabled FROM timescaledb_information.hypertables
            WHERE hypertable_name = 'trades_1m') THEN
        ALTER TABLE trades_1m SET (timescaledb.compress,
                                   timescaledb.compress_segmentby = 'exchange, market, symbol',
                                   timescaledb.compress_orderby   = 'bucket DESC');
    END IF;
END $$;
SELECT add_compression_policy('trades_1m', INTERVAL '7 days', if_not_exists => TRUE);

-- Rebuild bars from raw trades for [p_start, p_end). Bars repaired from an
-- exchange archive are authoritative and never overwritten here.
CREATE OR REPLACE FUNCTION refresh_trades_1m(p_start timestamptz, p_end timestamptz)
RETURNS integer LANGUAGE sql AS $$
    WITH upserted AS (
        INSERT INTO trades_1m AS t (
            exchange, market, symbol, bucket, open, high, low, close,
            volume, quote_volume, taker_buy_volume, taker_buy_quote_volume,
            taker_sell_volume, taker_sell_quote_volume, trade_count, source, updated_at)
        SELECT exchange, market, symbol, time_bucket(INTERVAL '1 minute', event_ts),
               first(price, event_ts), max(price), min(price), last(price, event_ts),
               sum(qty), sum(price * qty),
               coalesce(sum(qty)         FILTER (WHERE side = 'buy'),  0),
               coalesce(sum(price * qty) FILTER (WHERE side = 'buy'),  0),
               coalesce(sum(qty)         FILTER (WHERE side = 'sell'), 0),
               coalesce(sum(price * qty) FILTER (WHERE side = 'sell'), 0),
               count(*), 'live', now()
        FROM trades
        WHERE event_ts >= time_bucket(INTERVAL '1 minute', p_start) AND event_ts < p_end
        GROUP BY 1, 2, 3, 4
        ON CONFLICT (exchange, market, symbol, bucket) DO UPDATE SET
            open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
            volume = EXCLUDED.volume, quote_volume = EXCLUDED.quote_volume,
            taker_buy_volume = EXCLUDED.taker_buy_volume,
            taker_buy_quote_volume = EXCLUDED.taker_buy_quote_volume,
            taker_sell_volume = EXCLUDED.taker_sell_volume,
            taker_sell_quote_volume = EXCLUDED.taker_sell_quote_volume,
            trade_count = EXCLUDED.trade_count, source = 'live', updated_at = now()
        WHERE t.source <> 'archive'
        RETURNING 1
    )
    SELECT count(*)::integer FROM upserted;
$$;

-- ---------------------------------------------------------------- klines
CREATE TABLE IF NOT EXISTS klines (
    exchange      text             NOT NULL,
    market        text             NOT NULL,
    symbol        text             NOT NULL,
    interval      text             NOT NULL,             -- '1m'
    open_time     timestamptz      NOT NULL,
    close_time    timestamptz      NOT NULL,
    open          double precision NOT NULL,
    high          double precision NOT NULL,
    low           double precision NOT NULL,
    close         double precision NOT NULL,
    volume        double precision NOT NULL,             -- base
    quote_volume  double precision NOT NULL,
    received_ts   timestamptz      NOT NULL,
    source        text             NOT NULL,             -- 'ws' | 'rest' | 'legacy'
    PRIMARY KEY (exchange, market, symbol, interval, open_time)
);
SELECT create_hypertable('klines', by_range('open_time', INTERVAL '7 days'), if_not_exists => TRUE);
DO $$ BEGIN
    IF NOT (SELECT compression_enabled FROM timescaledb_information.hypertables
            WHERE hypertable_name = 'klines') THEN
        ALTER TABLE klines SET (timescaledb.compress,
                                timescaledb.compress_segmentby = 'exchange, market, symbol, interval',
                                timescaledb.compress_orderby   = 'open_time DESC');
    END IF;
END $$;
SELECT add_compression_policy('klines', INTERVAL '7 days', if_not_exists => TRUE);

-- ---------------------------------------------------------------- ingest_gaps
CREATE TABLE IF NOT EXISTS ingest_gaps (
    id          bigserial   PRIMARY KEY,
    exchange    text        NOT NULL,
    market      text        NOT NULL,
    symbol      text        NOT NULL,
    stream      text        NOT NULL,                    -- 'trades' | 'klines'
    gap_start   timestamptz NOT NULL,                    -- last data seen before the hole
    gap_end     timestamptz NOT NULL,                    -- first data seen after the hole
    reason      text        NOT NULL,                    -- 'reconnect' | 'startup'
    status      text        NOT NULL DEFAULT 'pending',  -- pending | awaiting_archive | filled | skipped | failed
    detail      text,
    attempts    integer     NOT NULL DEFAULT 0,
    next_try_at timestamptz NOT NULL DEFAULT now(),
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ingest_gaps_open_idx ON ingest_gaps (next_try_at)
    WHERE status IN ('pending', 'awaiting_archive');
