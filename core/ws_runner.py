"""Keeps one websocket connection alive, for any connector.

- subscribes on every (re)connect
- sends the connector's app-level heartbeat
- watchdog: no message for STALE_AFTER seconds -> drop and reconnect
- reconnects with exponential backoff + jitter
- tells the gap tracker when it connects and disconnects
"""
import asyncio
import logging
import random
import time
from typing import Awaitable, Callable

from websockets.asyncio.client import connect

from config.settings import (HEARTBEAT_INTERVAL, RECONNECT_BACKOFF_MAX, STABLE_CONNECTION,
                             STALE_AFTER)
from connectors.base import Connector, WsSpec
from core.models import Kline, Trade, utcnow

log = logging.getLogger(__name__)


class StaleConnection(Exception):
    pass


class WsRunner:
    def __init__(self, connector: Connector, spec: WsSpec,
                 on_event: Callable[[Trade | Kline], Awaitable[None]],
                 on_connect: Callable[[WsSpec], None],
                 on_disconnect: Callable[[WsSpec], None],
                 stop: asyncio.Event):
        self.connector = connector
        self.spec = spec
        self.on_event = on_event
        self.on_connect = on_connect
        self.on_disconnect = on_disconnect
        self.stop = stop
        self.last_msg = 0.0
        self.messages = 0

    async def run(self) -> None:
        attempt = 0
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                await self._session()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("%s connection lost: %s: %s", self.spec.name, type(e).__name__, e)
            finally:
                self.on_disconnect(self.spec)

            if self.stop.is_set():
                break
            attempt = 0 if time.monotonic() - started > STABLE_CONNECTION else attempt + 1
            delay = min(RECONNECT_BACKOFF_MAX, 2 ** attempt) * random.uniform(0.5, 1.0)
            log.info("%s reconnecting in %.1fs (attempt %d)", self.spec.name, delay, attempt)
            try:
                await asyncio.wait_for(self.stop.wait(), delay)
            except asyncio.TimeoutError:
                pass
        log.info("%s runner stopped", self.spec.name)

    async def _session(self) -> None:
        async with connect(self.spec.url, ping_interval=None, close_timeout=5,
                           max_size=2 ** 22, open_timeout=15) as ws:
            for msg in self.connector.subscribe_messages(self.spec):
                await ws.send(msg)
            log.info("%s connected to %s", self.spec.name, self.spec.url)
            self.last_msg = time.monotonic()
            self.on_connect(self.spec)

            tasks = [asyncio.create_task(self._read(ws)),
                     asyncio.create_task(self._heartbeat(ws)),
                     asyncio.create_task(self._watchdog()),
                     asyncio.create_task(self.stop.wait())]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            for t in done:
                if not t.cancelled() and t.exception():
                    raise t.exception()
            if not self.stop.is_set():
                raise ConnectionError("server closed the connection")

    async def _read(self, ws) -> None:
        async for raw in ws:
            self.last_msg = time.monotonic()
            self.messages += 1
            try:
                events = self.connector.parse(self.spec, raw, utcnow())
            except Exception:
                log.exception("%s could not parse message: %.300s", self.spec.name, raw)
                continue
            for event in events:
                await self.on_event(event)

    async def _heartbeat(self, ws) -> None:
        msg = self.connector.heartbeat_message()
        if msg is None:
            await asyncio.Event().wait()
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            await ws.send(msg)

    async def _watchdog(self) -> None:
        while True:
            await asyncio.sleep(5)
            silent = time.monotonic() - self.last_msg
            if silent > STALE_AFTER:
                raise StaleConnection(f"no message for {silent:.0f}s")
