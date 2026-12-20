"""Detects holes in each stream and records them in ingest_gaps for the repair worker.

A hole can only open when a connection drops or the process was not running, so
gaps are checked on the first event of each stream after a (re)connect or startup:

  trades: hole = (last trade seen, first trade after reconnect)
  klines: hole = [last open_time + 1m, first open_time after reconnect)

Checking only at that moment avoids false alarms from symbols that are simply quiet.
"""
import asyncio
import logging
from datetime import datetime, timedelta

from config.settings import MAX_REPAIR_AGE
from connectors.base import WsSpec
from core.models import Kline, StreamKey, Trade, utcnow
from storage import db

log = logging.getLogger(__name__)
ONE_MIN = timedelta(minutes=1)


class GapTracker:
    def __init__(self, pool, wake_repair: asyncio.Event):
        self.pool = pool
        self.wake_repair = wake_repair
        self.last: dict[StreamKey, datetime] = {}
        self.awaiting: dict[StreamKey, str] = {}   # key -> reason, until its first event arrives
        self._tasks: set[asyncio.Task] = set()

    async def load(self, keys: list[StreamKey]) -> None:
        for key in keys:
            ts = await db.last_seen(self.pool, key)
            if ts is not None:
                self.last[key] = ts
            self.awaiting[key] = "startup"
            log.info("last seen %s/%s/%s/%s: %s", key.exchange, key.market, key.symbol,
                     key.stream, ts)

    # called by WsRunner
    def on_connect(self, spec: WsSpec) -> None:
        pass

    def on_disconnect(self, spec: WsSpec) -> None:
        for key in spec.keys:
            self.awaiting.setdefault(key, "reconnect")

    def observe(self, event: Trade | Kline) -> None:
        key = event.key
        ts = event.event_ts if isinstance(event, Trade) else event.open_time
        reason = self.awaiting.pop(key, None)
        last = self.last.get(key)
        if reason is not None and last is not None:
            if isinstance(event, Trade):
                start, end = last, ts
            else:
                start, end = last + ONE_MIN, ts
            if end > start:
                t = asyncio.create_task(self._record(key, start, end, reason))
                self._tasks.add(t)
                t.add_done_callback(self._tasks.discard)
        if last is None or ts > last:
            self.last[key] = ts

    async def _record(self, key: StreamKey, start: datetime, end: datetime, reason: str) -> None:
        if start < utcnow() - MAX_REPAIR_AGE:
            status, detail = "skipped", f"older than MAX_REPAIR_AGE ({MAX_REPAIR_AGE})"
        else:
            status, detail = "pending", None
        try:
            gap_id = await db.record_gap(self.pool, key, start, end, reason, status, detail)
        except Exception:
            log.exception("could not record gap %s %s..%s", key, start, end)
            return
        log.warning("gap #%d %s/%s/%s/%s %s -> %s (%s, %s)", gap_id, key.exchange, key.market,
                    key.symbol, key.stream, start, end, end - start, status)
        if status == "pending":
            self.wake_repair.set()
