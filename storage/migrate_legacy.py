"""One-off: copy the old bybit_klines / bybit_trades data into the new schema.

    python -m storage.migrate_legacy

- bybit_klines -> klines (confirmed rows); minutes that were broken in the old table
  (no open price / never confirmed / missing) are re-fetched from the Bybit REST API.
- bybit_trades -> trades_1m bars, one day at a time (raw trades are not copied: the new
  trades table keeps only 3 hours).
The old tables are only read, never modified. Safe to re-run.
"""
import asyncio
import logging
import time
from datetime import timedelta

import aiohttp
import asyncpg

from config.settings import DB
from connectors.bybit import BybitConnector
from core.logging_setup import setup_logging
from storage import db

log = logging.getLogger("migrate")
MARKET_SQL = "CASE category WHEN 'linear' THEN 'perp' ELSE category END"

KLINES_SQL = f"""
INSERT INTO klines (exchange, market, symbol, interval, open_time, close_time, open, high, low,
                    close, volume, quote_volume, received_ts, source)
SELECT 'bybit', {MARKET_SQL}, symbol, '1m', opentime,
       opentime + interval '1 minute' - interval '1 millisecond',
       openprice, highprice, lowprice, closeprice, volume, quotevolume, ts, 'legacy'
FROM bybit_klines
WHERE confirm AND openprice IS NOT NULL
ON CONFLICT DO NOTHING
"""

# Holes in the copied legacy klines (broken rows were not copied, so they show up here too).
MISSING_KLINES_SQL = """
SELECT market, symbol, prev + interval '1 minute' AS gap_start, open_time AS gap_end
FROM (SELECT market, symbol, open_time,
             lag(open_time) OVER (PARTITION BY market, symbol ORDER BY open_time) AS prev
      FROM klines WHERE exchange = 'bybit' AND source = 'legacy') x
WHERE open_time - prev > interval '1 minute'
ORDER BY 1, 2, 3
"""

# Old table is partitioned on receive time (ts); widen that range so minutes at the day
# boundary are complete, and bucket on exchange time (event_ts).
BARS_SQL = f"""
INSERT INTO trades_1m (exchange, market, symbol, bucket, open, high, low, close, volume,
                       quote_volume, taker_buy_volume, taker_buy_quote_volume, taker_sell_volume,
                       taker_sell_quote_volume, trade_count, source)
SELECT 'bybit', {MARKET_SQL}, symbol, time_bucket(interval '1 minute', event_ts),
       first(price, event_ts), max(price), min(price), last(price, event_ts),
       sum(volume), sum(price * volume),
       coalesce(sum(volume)         FILTER (WHERE side = 'Buy'),  0),
       coalesce(sum(price * volume) FILTER (WHERE side = 'Buy'),  0),
       coalesce(sum(volume)         FILTER (WHERE side = 'Sell'), 0),
       coalesce(sum(price * volume) FILTER (WHERE side = 'Sell'), 0),
       count(*), 'legacy'
FROM bybit_trades
WHERE ts >= $1::timestamptz - interval '5 minutes' AND ts < $2::timestamptz + interval '5 minutes'
  AND event_ts >= $1::timestamptz AND event_ts < $2::timestamptz
GROUP BY 1, 2, 3, 4
ON CONFLICT DO NOTHING
"""


async def main() -> None:
    setup_logging()
    pool = await db.create_pool()
    await db.apply_schema(pool)

    res = await pool.execute(KLINES_SQL)
    log.info("klines copied: %s", res)

    missing = await pool.fetch(MISSING_KLINES_SQL)
    log.info("%d holes in old kline data, re-fetching from REST", len(missing))
    connector = BybitConnector()
    fetched = 0
    async with aiohttp.ClientSession() as session:
        for r in missing:
            k = await connector.fetch_klines(session, r["market"], r["symbol"], r["gap_start"],
                                             r["gap_end"])
            await db.upsert_klines(pool, k)
            fetched += len(k)
    log.info("kline repair done: %d candles fetched", fetched)

    lo, hi = await pool.fetchrow("SELECT min(ts), max(ts) FROM bybit_trades")  # index-only, fast
    await pool.close()

    # Each day scans ~1 GB of the old table: no statement timeout, a few days in parallel.
    day = lo.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
    days = []
    while day <= hi:
        days.append(day)
        day += timedelta(days=1)
    big = await asyncpg.create_pool(**DB, min_size=1, max_size=3, command_timeout=None)
    sem = asyncio.Semaphore(3)

    async def one(d):
        async with sem:
            t0 = time.monotonic()
            res = await big.execute(BARS_SQL, d, d + timedelta(days=1))
            log.info("trades_1m %s: %s (%.0fs)", d.date(), res, time.monotonic() - t0)

    await asyncio.gather(*(one(d) for d in days))
    await big.close()
    log.info("migration done")


if __name__ == "__main__":
    asyncio.run(main())
