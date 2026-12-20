"""The interface every exchange connector implements.

Everything exchange-specific (URLs, subscribe format, heartbeat, message parsing,
REST and archive formats) lives in a connector. Everything else in the pipeline
only sees core.models types.
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date, datetime

import aiohttp
import polars as pl

from core.models import Kline, StreamKey, Trade


@dataclass
class WsSpec:
    """One websocket connection: a market and the symbols/streams it carries."""
    exchange: str
    market: str
    url: str
    symbols: list[str]
    streams: tuple[str, ...] = ("trades", "klines")
    keys: list[StreamKey] = field(init=False)

    def __post_init__(self):
        self.keys = [StreamKey(self.exchange, self.market, s, st)
                     for s in self.symbols for st in self.streams]

    @property
    def name(self) -> str:
        return f"{self.exchange}/{self.market}"


# Columns of the DataFrame returned by Connector.archive_trades
ARCHIVE_SCHEMA = {"event_ts_ms": pl.Int64, "price": pl.Float64, "qty": pl.Float64, "side": pl.Utf8}


class Connector(ABC):
    name: str

    # ---------------------------------------------------------------- live
    @abstractmethod
    def ws_specs(self) -> list[WsSpec]: ...

    @abstractmethod
    def subscribe_messages(self, spec: WsSpec) -> list[str]: ...

    @abstractmethod
    def heartbeat_message(self) -> str | None: ...

    @abstractmethod
    def parse(self, spec: WsSpec, raw: str | bytes, received_ts: datetime) -> list[Trade | Kline]:
        """Turn one raw message into events. Control messages return []."""

    # ---------------------------------------------------------------- repair
    @abstractmethod
    async def fetch_klines(self, session: aiohttp.ClientSession, market: str, symbol: str,
                           start: datetime, end: datetime) -> list[Kline]:
        """Closed 1m klines with open_time in [start, end)."""

    @abstractmethod
    async def fetch_recent_trades(self, session: aiohttp.ClientSession,
                                  market: str, symbol: str) -> list[Trade]:
        """The most recent trades the REST API will give."""

    @abstractmethod
    def archive_url(self, market: str, symbol: str, day: date) -> str | None:
        """URL of the daily trade archive, or None if the exchange has none."""

    @abstractmethod
    def read_archive(self, market: str, path: str) -> pl.LazyFrame:
        """Lazily read a downloaded, decompressed archive into ARCHIVE_SCHEMA columns."""
