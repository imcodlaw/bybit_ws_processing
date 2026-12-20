"""Exchange-neutral data types. Connectors turn raw exchange messages into these."""
from dataclasses import dataclass
from datetime import datetime, timezone


def ms_to_dt(ms: int | float) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(slots=True, frozen=True)
class StreamKey:
    """One logical data stream, e.g. bybit/perp/BTCUSDT/trades."""
    exchange: str
    market: str
    symbol: str
    stream: str  # 'trades' | 'klines'


@dataclass(slots=True)
class Trade:
    exchange: str
    market: str
    symbol: str
    trade_id: str
    event_ts: datetime
    received_ts: datetime
    price: float
    qty: float
    side: str      # taker side: 'buy' | 'sell'
    source: str    # 'ws' | 'rest'

    @property
    def key(self) -> StreamKey:
        return StreamKey(self.exchange, self.market, self.symbol, "trades")

    def row(self) -> tuple:
        return (self.exchange, self.market, self.symbol, self.trade_id, self.event_ts,
                self.received_ts, self.price, self.qty, self.side, self.source)


@dataclass(slots=True)
class Kline:
    """A closed candle."""
    exchange: str
    market: str
    symbol: str
    interval: str  # '1m'
    open_time: datetime
    close_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: float
    received_ts: datetime
    source: str    # 'ws' | 'rest'

    @property
    def key(self) -> StreamKey:
        return StreamKey(self.exchange, self.market, self.symbol, "klines")

    def row(self) -> tuple:
        return (self.exchange, self.market, self.symbol, self.interval, self.open_time,
                self.close_time, self.open, self.high, self.low, self.close, self.volume,
                self.quote_volume, self.received_ts, self.source)
