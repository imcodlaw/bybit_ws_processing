"""Bybit v5 public market data."""
import json
import logging
from datetime import date, datetime

import aiohttp
import polars as pl

from config.settings import BYBIT
from connectors.base import Connector, WsSpec
from core.models import Kline, Trade, ms_to_dt, utcnow

log = logging.getLogger(__name__)

# exchange-neutral market -> Bybit category
CATEGORY = {"spot": "spot", "perp": "linear"}
MARKET = {v: k for k, v in CATEGORY.items()}
RECENT_TRADE_LIMIT = {"spot": 60, "perp": 1000}   # REST maximums
SUBSCRIBE_CHUNK = 10                              # spot allows at most 10 args per request


class BybitConnector(Connector):
    name = "bybit"

    def __init__(self, cfg: dict = BYBIT):
        self.cfg = cfg

    # ---------------------------------------------------------------- live
    def ws_specs(self) -> list[WsSpec]:
        return [WsSpec(self.name, market, f"{self.cfg['ws_url']}/{CATEGORY[market]}", symbols)
                for market, symbols in self.cfg["markets"].items()]

    def subscribe_messages(self, spec: WsSpec) -> list[str]:
        args = []
        for s in spec.symbols:
            if "trades" in spec.streams:
                args.append(f"publicTrade.{s}")
            if "klines" in spec.streams:
                args.append(f"kline.1.{s}")
        return [json.dumps({"req_id": f"{spec.market}-{i}", "op": "subscribe",
                            "args": args[i:i + SUBSCRIBE_CHUNK]})
                for i in range(0, len(args), SUBSCRIBE_CHUNK)]

    def heartbeat_message(self) -> str:
        return json.dumps({"op": "ping"})

    def parse(self, spec: WsSpec, raw, received_ts: datetime) -> list[Trade | Kline]:
        msg = json.loads(raw)
        topic = msg.get("topic")
        if topic is None:
            # control: subscribe ack, pong, errors
            if msg.get("op") == "subscribe":
                if msg.get("success"):
                    log.info("%s subscribed (%s)", spec.name, msg.get("req_id"))
                else:
                    log.error("%s subscribe FAILED: %s", spec.name, msg)
            return []

        if topic.startswith("publicTrade."):
            return [
                Trade(
                    exchange=self.name, market=spec.market, symbol=t["s"], trade_id=str(t["i"]),
                    event_ts=ms_to_dt(int(t["T"])), received_ts=received_ts,
                    price=float(t["p"]), qty=float(t["v"]), side=t["S"].lower(), source="ws",
                )
                for t in msg["data"]
            ]

        if topic.startswith("kline."):
            symbol = topic.rsplit(".", 1)[-1]
            return [self._kline(spec.market, symbol, k, received_ts, "ws")
                    for k in msg["data"] if k.get("confirm")]

        return []

    def _kline(self, market, symbol, k: dict, received_ts, source) -> Kline:
        start = int(k["start"])
        return Kline(
            exchange=self.name, market=market, symbol=symbol, interval="1m",
            open_time=ms_to_dt(start), close_time=ms_to_dt(int(k.get("end", start + 59_999))),
            open=float(k["open"]), high=float(k["high"]), low=float(k["low"]),
            close=float(k["close"]), volume=float(k["volume"]), quote_volume=float(k["turnover"]),
            received_ts=received_ts, source=source,
        )

    # ---------------------------------------------------------------- repair
    async def _get(self, session, path, params) -> dict:
        async with session.get(f"{self.cfg['rest_url']}/{path}", params=params,
                               timeout=aiohttp.ClientTimeout(total=20)) as resp:
            resp.raise_for_status()
            body = await resp.json()
        if body.get("retCode") != 0:
            raise RuntimeError(f"bybit {path} error: {body.get('retCode')} {body.get('retMsg')}")
        return body["result"]

    async def fetch_klines(self, session, market, symbol, start, end) -> list[Kline]:
        """Closed 1m klines with open_time in [start, end), paging 1000 at a time."""
        out: dict[int, Kline] = {}
        now = utcnow()
        cursor = int(start.timestamp() * 1000)
        end_ms = int(end.timestamp() * 1000) - 1
        while cursor <= end_ms:
            page_end = min(end_ms, cursor + 999 * 60_000)
            result = await self._get(session, "kline", {
                "category": CATEGORY[market], "symbol": symbol, "interval": "1",
                "start": cursor, "end": page_end, "limit": 1000})
            for row in result["list"]:  # [start, open, high, low, close, volume, turnover], newest first
                st = int(row[0])
                if st + 60_000 > now.timestamp() * 1000:
                    continue  # still open
                out[st] = self._kline(market, symbol, {
                    "start": st, "open": row[1], "high": row[2], "low": row[3], "close": row[4],
                    "volume": row[5], "turnover": row[6]}, now, "rest")
            cursor = page_end + 1
        return [out[k] for k in sorted(out)]

    async def fetch_recent_trades(self, session, market, symbol) -> list[Trade]:
        result = await self._get(session, "recent-trade", {
            "category": CATEGORY[market], "symbol": symbol, "limit": RECENT_TRADE_LIMIT[market]})
        now = utcnow()
        return [
            Trade(exchange=self.name, market=market, symbol=symbol, trade_id=str(t["execId"]),
                  event_ts=ms_to_dt(int(t["time"])), received_ts=now, price=float(t["price"]),
                  qty=float(t["size"]), side=t["side"].lower(), source="rest")
            for t in result["list"]
        ]

    def archive_url(self, market, symbol, day: date) -> str:
        base = self.cfg["archive_url"]
        if market == "spot":
            return f"{base}/spot/{symbol}/{symbol}_{day.isoformat()}.csv.gz"
        return f"{base}/trading/{symbol}/{symbol}{day.isoformat()}.csv.gz"

    def read_archive(self, market, path) -> pl.LazyFrame:
        lf = pl.scan_csv(path, infer_schema=False)
        if market == "spot":
            # id,timestamp(ms),price,volume,side(lowercase),rpi
            return lf.select(
                pl.col("timestamp").cast(pl.Int64).alias("event_ts_ms"),
                pl.col("price").cast(pl.Float64),
                pl.col("volume").cast(pl.Float64).alias("qty"),
                pl.col("side").str.to_lowercase(),
            )
        # timestamp(s, fractional),symbol,side,size,price,tickDirection,trdMatchID,...
        return lf.select(
            (pl.col("timestamp").cast(pl.Float64) * 1000).round().cast(pl.Int64).alias("event_ts_ms"),
            pl.col("price").cast(pl.Float64),
            pl.col("size").cast(pl.Float64).alias("qty"),
            pl.col("side").str.to_lowercase(),
        )

