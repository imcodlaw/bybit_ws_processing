"""Postgres/TimescaleDB access. All SQL lives here."""
import logging
from datetime import datetime
from pathlib import Path

import asyncpg

from config.settings import DB
from core.models import Kline, StreamKey, Trade

log = logging.getLogger(__name__)
SCHEMA_FILE = Path(__file__).with_name("schema.sql")


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(**DB, min_size=2, max_size=8, command_timeout=120)


async def apply_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA_FILE.read_text())


# ---------------------------------------------------------------- writes
_TRADES_SQL = """
INSERT INTO trades (exchange, market, symbol, trade_id, event_ts, received_ts, price, qty, side, source)
SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[],
                     $6::timestamptz[], $7::float8[], $8::float8[], $9::text[], $10::text[])
ON CONFLICT DO NOTHING
"""

_KLINES_SQL = """
INSERT INTO klines (exchange, market, symbol, interval, open_time, close_time, open, high, low,
                    close, volume, quote_volume, received_ts, source)
SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[],
                     $6::timestamptz[], $7::float8[], $8::float8[], $9::float8[], $10::float8[],
                     $11::float8[], $12::float8[], $13::timestamptz[], $14::text[])
ON CONFLICT (exchange, market, symbol, interval, open_time) DO UPDATE SET
    close_time = EXCLUDED.close_time, open = EXCLUDED.open, high = EXCLUDED.high,
    low = EXCLUDED.low, close = EXCLUDED.close, volume = EXCLUDED.volume,
    quote_volume = EXCLUDED.quote_volume, received_ts = EXCLUDED.received_ts,
    source = EXCLUDED.source
"""


def _columns(rows: list[tuple]) -> list[list]:
    return [list(col) for col in zip(*rows)]


async def insert_trades(pool, trades: list[Trade]) -> None:
    if trades:
        await pool.execute(_TRADES_SQL, *_columns([t.row() for t in trades]))


async def upsert_klines(pool, klines: list[Kline]) -> None:
    if klines:
        await pool.execute(_KLINES_SQL, *_columns([k.row() for k in klines]))


async def refresh_trades_1m(pool, start: datetime, end: datetime) -> int:
    return await pool.fetchval("SELECT refresh_trades_1m($1, $2)", start, end)


_BARS_SQL = """
INSERT INTO trades_1m (exchange, market, symbol, bucket, open, high, low, close, volume,
                       quote_volume, taker_buy_volume, taker_buy_quote_volume, taker_sell_volume,
                       taker_sell_quote_volume, trade_count, source, updated_at)
SELECT *, now() FROM unnest($1::text[], $2::text[], $3::text[], $4::timestamptz[], $5::float8[],
                            $6::float8[], $7::float8[], $8::float8[], $9::float8[], $10::float8[],
                            $11::float8[], $12::float8[], $13::float8[], $14::float8[],
                            $15::int8[], $16::text[])
ON CONFLICT (exchange, market, symbol, bucket) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, quote_volume = EXCLUDED.quote_volume,
    taker_buy_volume = EXCLUDED.taker_buy_volume,
    taker_buy_quote_volume = EXCLUDED.taker_buy_quote_volume,
    taker_sell_volume = EXCLUDED.taker_sell_volume,
    taker_sell_quote_volume = EXCLUDED.taker_sell_quote_volume,
    trade_count = EXCLUDED.trade_count, source = EXCLUDED.source, updated_at = now()
"""


async def upsert_bars(pool, rows: list[tuple]) -> None:
    """rows: (exchange, market, symbol, bucket, open, high, low, close, volume, quote_volume,
    taker_buy_volume, taker_buy_quote_volume, taker_sell_volume, taker_sell_quote_volume,
    trade_count, source)"""
    if rows:
        await pool.execute(_BARS_SQL, *_columns(rows))


# ---------------------------------------------------------------- last-seen (for startup gaps)
async def last_seen(pool, key: StreamKey) -> datetime | None:
    """Latest data we have for a stream. For trades: the newest raw trade, or the end of the
    newest 1m bar if raw trades have aged out. For klines: the newest open_time."""
    if key.stream == "trades":
        ts = await pool.fetchval(
            "SELECT event_ts FROM trades WHERE exchange=$1 AND market=$2 AND symbol=$3 "
            "ORDER BY event_ts DESC LIMIT 1", key.exchange, key.market, key.symbol)
        if ts is None:
            ts = await pool.fetchval(
                "SELECT bucket + interval '1 minute' FROM trades_1m "
                "WHERE exchange=$1 AND market=$2 AND symbol=$3 ORDER BY bucket DESC LIMIT 1",
                key.exchange, key.market, key.symbol)
        return ts
    return await pool.fetchval(
        "SELECT open_time FROM klines WHERE exchange=$1 AND market=$2 AND symbol=$3 "
        "AND interval='1m' ORDER BY open_time DESC LIMIT 1", key.exchange, key.market, key.symbol)


# ---------------------------------------------------------------- gaps
async def record_gap(pool, key: StreamKey, start: datetime, end: datetime, reason: str,
                     status: str = "pending", detail: str | None = None) -> int:
    return await pool.fetchval(
        "INSERT INTO ingest_gaps (exchange, market, symbol, stream, gap_start, gap_end, reason, "
        "status, detail) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id",
        key.exchange, key.market, key.symbol, key.stream, start, end, reason, status, detail)


async def due_gaps(pool, limit: int = 50) -> list[asyncpg.Record]:
    return await pool.fetch(
        "SELECT * FROM ingest_gaps WHERE status IN ('pending','awaiting_archive') "
        "AND next_try_at <= now() ORDER BY gap_start LIMIT $1", limit)


async def update_gap(pool, gap_id: int, status: str, detail: str | None = None,
                     next_try_at: datetime | None = None) -> None:
    await pool.execute(
        "UPDATE ingest_gaps SET status=$2, detail=$3, attempts=attempts+1, "
        "next_try_at=coalesce($4, next_try_at), updated_at=now() WHERE id=$1",
        gap_id, status, detail, next_try_at)
