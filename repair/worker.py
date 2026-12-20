"""Repairs the gaps recorded in ingest_gaps.

klines : re-fetched over REST (complete, any age).
trades : 1. right away, the REST "recent trades" endpoint (Bybit: last 1000 perp / 60 spot
            trades). If that reaches back past the start of the gap, the gap is filled with
            real trades and the 1m bars are rebuilt.
         2. otherwise, once the exchange publishes its daily trade archive (next day), the
            1m bars for every minute touched by the gap are rebuilt from the archive and
            marked source='archive'. Raw trades are not restored: they would be past the
            3-hour retention by then anyway.
Gap state lives in the database, so repairs survive restarts.
"""
import asyncio
import gzip
import logging
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiohttp
import polars as pl

from config.settings import ARCHIVE_GIVE_UP, ARCHIVE_RETRY
from connectors.base import Connector
from core.models import StreamKey, utcnow
from storage import db

log = logging.getLogger(__name__)
ONE_MIN = timedelta(minutes=1)
REST_TRADES_MAX_AGE = timedelta(hours=2)   # older than this, recent-trades can't help
MAX_ATTEMPTS = 20


def floor_min(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


def archive_days(start: datetime, end: datetime) -> list:
    """UTC dates covered by [start, end]."""
    d, last, out = start.astimezone(timezone.utc).date(), end.astimezone(timezone.utc).date(), []
    while d <= last:
        out.append(d)
        d += timedelta(days=1)
    return out


class RepairWorker:
    def __init__(self, pool, connectors: dict[str, Connector], wake: asyncio.Event,
                 stop: asyncio.Event):
        self.pool = pool
        self.connectors = connectors
        self.wake = wake
        self.stop = stop

    async def run(self) -> None:
        async with aiohttp.ClientSession() as session:
            while not self.stop.is_set():
                self.wake.clear()
                try:
                    for gap in await db.due_gaps(self.pool):
                        if self.stop.is_set():
                            break
                        await self._repair_one(session, gap)
                except Exception:
                    log.exception("repair loop error")
                await self._sleep(60)
        log.info("repair worker stopped")

    async def _sleep(self, seconds: float) -> None:
        wake = asyncio.create_task(self.wake.wait())
        stop = asyncio.create_task(self.stop.wait())
        await asyncio.wait([wake, stop], timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
        wake.cancel()
        stop.cancel()

    async def _repair_one(self, session, gap) -> None:
        key = StreamKey(gap["exchange"], gap["market"], gap["symbol"], gap["stream"])
        tag = f"gap #{gap['id']} {key.market}/{key.symbol}/{key.stream}"
        connector = self.connectors[key.exchange]
        try:
            if key.stream == "klines":
                status, detail, next_try = await self._klines(session, connector, key, gap)
            elif gap["status"] == "pending" and utcnow() - gap["gap_end"] < REST_TRADES_MAX_AGE:
                status, detail, next_try = await self._trades_rest(session, connector, key, gap)
            else:
                status, detail, next_try = await self._trades_archive(session, connector, key, gap)
        except Exception as e:
            log.exception("%s repair failed", tag)
            if gap["attempts"] + 1 >= MAX_ATTEMPTS:
                status, detail, next_try = "failed", f"{type(e).__name__}: {e}", None
            else:
                delay = timedelta(minutes=min(60, 2 ** gap["attempts"]))
                status, detail, next_try = gap["status"], f"{type(e).__name__}: {e}", utcnow() + delay
        await db.update_gap(self.pool, gap["id"], status, detail, next_try)
        log.info("%s -> %s: %s", tag, status, detail)

    # ---------------------------------------------------------------- klines
    async def _klines(self, session, connector, key, gap):
        start, end = gap["gap_start"], gap["gap_end"]
        klines = await connector.fetch_klines(session, key.market, key.symbol, start, end)
        await db.upsert_klines(self.pool, klines)
        expected = int((end - start) / ONE_MIN)
        return "filled", f"rest: {len(klines)}/{expected} candles", None

    # ---------------------------------------------------------------- trades via REST
    async def _trades_rest(self, session, connector, key, gap):
        start, end = gap["gap_start"], gap["gap_end"]
        trades = await connector.fetch_recent_trades(session, key.market, key.symbol)
        in_gap = [t for t in trades if start <= t.event_ts <= end]
        await db.insert_trades(self.pool, in_gap)
        await db.refresh_trades_1m(self.pool, start, floor_min(end) + ONE_MIN)
        oldest = min((t.event_ts for t in trades), default=None)
        if oldest is not None and oldest <= start:
            return "filled", f"rest: {len(in_gap)} trades", None
        reach = f"REST reached back to {oldest}" if oldest else "REST returned nothing"
        return ("awaiting_archive", f"rest: {len(in_gap)} trades, partial ({reach})",
                self._archive_eta(end))

    @staticmethod
    def _archive_eta(gap_end: datetime) -> datetime:
        """The day's archive appears some time the next day (UTC)."""
        next_day = (gap_end.astimezone(timezone.utc) + timedelta(days=1)).date()
        return datetime(next_day.year, next_day.month, next_day.day, 2, tzinfo=timezone.utc)

    # ---------------------------------------------------------------- trades via archive
    async def _trades_archive(self, session, connector, key, gap):
        start, end = gap["gap_start"], gap["gap_end"]
        days = archive_days(start, end)
        urls = [connector.archive_url(key.market, key.symbol, d) for d in days]
        if any(u is None for u in urls):
            return "failed", f"{key.exchange} has no trade archive for {key.market}", None

        with tempfile.TemporaryDirectory(prefix="trade_archive_") as tmp:
            paths = []
            for url in urls:
                path = Path(tmp) / Path(url).name
                if not await self._download(session, url, path):
                    if utcnow() - end > ARCHIVE_GIVE_UP:
                        return "failed", f"archive never appeared: {url}", None
                    return ("awaiting_archive", f"archive not published yet: {url}",
                            utcnow() + ARCHIVE_RETRY)
                paths.append(path)
            rows = await asyncio.to_thread(self._bars_from_archive, connector, key, paths,
                                           floor_min(start), floor_min(end) + ONE_MIN)
        await db.upsert_bars(self.pool, rows)
        return "filled", f"archive: rebuilt {len(rows)} 1m bars", None

    @staticmethod
    async def _download(session, url: str, path: Path) -> bool:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=1800)) as resp:
            if resp.status == 404:
                return False
            resp.raise_for_status()
            with path.open("wb") as f:
                async for chunk in resp.content.iter_chunked(1 << 20):
                    f.write(chunk)
        return True

    @staticmethod
    def _bars_from_archive(connector, key: StreamKey, gz_paths: list[Path],
                           lo: datetime, hi: datetime) -> list[tuple]:
        frames = []
        for gz in gz_paths:
            csv = gz.with_suffix("")  # strip .gz
            with gzip.open(gz, "rb") as src, csv.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            frames.append(connector.read_archive(key.market, str(csv)))
        lo_ms, hi_ms = int(lo.timestamp() * 1000), int(hi.timestamp() * 1000)
        ts, price, qty, side = pl.col("event_ts_ms"), pl.col("price"), pl.col("qty"), pl.col("side")
        buy, sell = side == "buy", side == "sell"
        bars = (
            pl.concat(frames)
            .filter((ts >= lo_ms) & (ts < hi_ms))
            .sort("event_ts_ms", maintain_order=True)
            .with_columns(bucket=(ts // 60_000) * 60_000, quote=price * qty)
            .group_by("bucket", maintain_order=True)
            .agg(open=price.first(), high=price.max(), low=price.min(), close=price.last(),
                 volume=qty.sum(), quote_volume=pl.col("quote").sum(),
                 taker_buy_volume=qty.filter(buy).sum(),
                 taker_buy_quote_volume=pl.col("quote").filter(buy).sum(),
                 taker_sell_volume=qty.filter(sell).sum(),
                 taker_sell_quote_volume=pl.col("quote").filter(sell).sum(),
                 trade_count=pl.len())
            .collect()
        )
        return [
            (key.exchange, key.market, key.symbol,
             datetime.fromtimestamp(r["bucket"] / 1000, tz=timezone.utc),
             r["open"], r["high"], r["low"], r["close"], r["volume"], r["quote_volume"],
             r["taker_buy_volume"], r["taker_buy_quote_volume"], r["taker_sell_volume"],
             r["taker_sell_quote_volume"], int(r["trade_count"]), "archive")
            for r in bars.iter_rows(named=True)
        ]
