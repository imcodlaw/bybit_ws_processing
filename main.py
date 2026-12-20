"""Real-time market data pipeline.

    python main.py

websocket -> connector.parse -> gap tracker -> batch writers -> TimescaleDB
                                     \\-> ingest_gaps -> repair worker (REST / daily archive)
every minute: trades -> trades_1m bars

If any component fails unexpectedly the whole process exits non-zero so a supervisor
(pm2/systemd) restarts it; on restart the gap from the last stored data is repaired.
"""
import asyncio
import logging
import signal
from datetime import datetime, timezone

from config.settings import BAR_REFRESH_DELAY, BAR_REFRESH_LOOKBACK
from connectors.bybit import BybitConnector
from core.batch_writer import BatchWriter
from core.gaps import GapTracker
from core.logging_setup import setup_logging
from core.models import Trade, utcnow
from core.ws_runner import WsRunner
from repair.worker import RepairWorker
from storage import db

log = logging.getLogger("main")


async def bar_refresher(pool, stop: asyncio.Event) -> None:
    """Rebuild the last few minutes of trades_1m shortly after every minute boundary."""
    while not stop.is_set():
        now = datetime.now(timezone.utc)
        wait = 60 - now.second - now.microsecond / 1e6 + BAR_REFRESH_DELAY
        try:
            await asyncio.wait_for(stop.wait(), wait)
        except asyncio.TimeoutError:
            pass
        try:
            end = utcnow()
            n = await db.refresh_trades_1m(pool, end - BAR_REFRESH_LOOKBACK, end)
            log.debug("trades_1m refreshed: %d bars", n)
        except Exception:
            log.exception("trades_1m refresh failed")


async def main() -> None:
    setup_logging()
    pool = await db.create_pool()
    await db.apply_schema(pool)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    connectors = [BybitConnector()]
    specs = [(c, spec) for c in connectors for spec in c.ws_specs()]

    trade_writer = BatchWriter("trades", lambda b: db.insert_trades(pool, b))
    kline_writer = BatchWriter("klines", lambda b: db.upsert_klines(pool, b), max_rows=1000)

    wake_repair = asyncio.Event()
    gaps = GapTracker(pool, wake_repair)
    await gaps.load([key for _, spec in specs for key in spec.keys])

    async def on_event(event) -> None:
        gaps.observe(event)
        await (trade_writer if isinstance(event, Trade) else kline_writer).put(event)

    runners = [WsRunner(c, spec, on_event, gaps.on_connect, gaps.on_disconnect, stop)
               for c, spec in specs]
    repair = RepairWorker(pool, {c.name: c for c in connectors}, wake_repair, stop)

    try:
        async with asyncio.TaskGroup() as tg:
            writer_tasks = [tg.create_task(trade_writer.run()), tg.create_task(kline_writer.run())]
            runner_tasks = [tg.create_task(r.run()) for r in runners]
            tg.create_task(repair.run())
            tg.create_task(bar_refresher(pool, stop))

            await stop.wait()
            log.info("shutting down: closing websockets")
            await asyncio.gather(*runner_tasks)
            log.info("flushing writers")
            trade_writer.close()
            kline_writer.close()
            await asyncio.gather(*writer_tasks)
            end = utcnow()
            await db.refresh_trades_1m(pool, end - BAR_REFRESH_LOOKBACK, end)
    finally:
        await pool.close()
        log.info("stopped")


if __name__ == "__main__":
    asyncio.run(main())
