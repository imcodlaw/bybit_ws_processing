"""Buffers rows and writes them in batches: on size or on interval, with retries.

The queue is bounded. If the database is down long enough to fill it, put() blocks,
the websocket stops being read, the connection is declared stale and dropped, and
the resulting hole is recorded and repaired like any other disconnect. Nothing is
silently thrown away.
"""
import asyncio
import logging
import time
from pathlib import Path
from typing import Awaitable, Callable

import asyncpg

from config.settings import FLUSH_INTERVAL, FLUSH_MAX_ROWS, LOG_FILE, WRITER_QUEUE_MAX

# Errors caused by the rows themselves: retrying will never help.
BAD_DATA_ERRORS = (asyncpg.exceptions.DataError, asyncpg.exceptions.IntegrityConstraintViolationError)
DEAD_LETTER_DIR = LOG_FILE.parent / "dead_letter"

log = logging.getLogger(__name__)


class BatchWriter:
    def __init__(self, name: str, flush: Callable[[list], Awaitable[None]],
                 max_rows: int = FLUSH_MAX_ROWS, interval: float = FLUSH_INTERVAL,
                 maxsize: int = WRITER_QUEUE_MAX):
        self.name = name
        self._flush = flush
        self.max_rows = max_rows
        self.interval = interval
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=maxsize)
        self._closing = asyncio.Event()
        self.written = 0

    async def put(self, item) -> None:
        await self.queue.put(item)

    def close(self) -> None:
        """Stop after everything already queued has been written."""
        self._closing.set()

    async def run(self) -> None:
        last_report = time.monotonic()
        while True:
            batch = await self._collect()
            if batch:
                await self._write(batch)
            if self._closing.is_set() and self.queue.empty():
                log.info("%s writer drained (%d rows total)", self.name, self.written)
                return
            if time.monotonic() - last_report > 60:
                log.info("%s writer: %d rows written, %d queued", self.name, self.written,
                         self.queue.qsize())
                last_report = time.monotonic()

    async def _collect(self) -> list:
        batch = []
        deadline = time.monotonic() + self.interval
        while len(batch) < self.max_rows:
            try:
                batch.append(self.queue.get_nowait())
                continue
            except asyncio.QueueEmpty:
                pass
            if self._closing.is_set():
                break
            timeout = deadline - time.monotonic()
            if timeout <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(self.queue.get(), timeout))
            except asyncio.TimeoutError:
                break
        return batch

    async def _write(self, batch: list) -> None:
        delay = 1.0
        while True:
            try:
                await self._flush(batch)
                self.written += len(batch)
                return
            except BAD_DATA_ERRORS:
                path = self._dead_letter(batch)
                log.exception("%s writer: %d rows rejected by the database, saved to %s",
                              self.name, len(batch), path)
                return
            except Exception:
                log.exception("%s writer: insert of %d rows failed, retrying in %.0fs",
                              self.name, len(batch), delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    def _dead_letter(self, batch: list) -> Path:
        DEAD_LETTER_DIR.mkdir(parents=True, exist_ok=True)
        path = DEAD_LETTER_DIR / f"{self.name}-{int(time.time())}.txt"
        with path.open("a") as f:
            for item in batch:
                f.write(repr(item) + "\n")
        return path
