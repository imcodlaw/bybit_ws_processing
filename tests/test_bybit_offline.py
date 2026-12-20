"""Offline tests: parsing, subscription chunking, gap detection, archive -> bars.

    python -m pytest tests -q
"""
import asyncio
import gzip
import json
from datetime import datetime, timedelta, timezone

import pytest

from connectors.bybit import BybitConnector
from core import gaps as gaps_mod
from core.gaps import GapTracker
from core.models import Kline, StreamKey, Trade, ms_to_dt
from repair.worker import RepairWorker, archive_days

C = BybitConnector()
PERP, SPOT = [s for s in C.ws_specs() if s.market == "perp"][0], [s for s in C.ws_specs() if s.market == "spot"][0]
NOW = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


def test_specs_and_urls():
    assert PERP.url.endswith("/linear") and SPOT.url.endswith("/spot")


def test_subscribe_chunks_respect_spot_limit():
    spec = type(SPOT)("bybit", "spot", SPOT.url, [f"S{i}USDT" for i in range(7)])
    msgs = [json.loads(m) for m in C.subscribe_messages(spec)]
    assert all(len(m["args"]) <= 10 for m in msgs)
    assert sum(len(m["args"]) for m in msgs) == 14


def test_parse_trades():
    raw = json.dumps({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1797743674900,
                      "data": [{"T": 1797743674895, "s": "BTCUSDT", "S": "Buy", "v": "0.01",
                                "p": "46419.1", "L": "PlusTick", "i": "abc-1", "BT": False}]})
    [t] = C.parse(PERP, raw, NOW)
    assert isinstance(t, Trade)
    assert (t.market, t.symbol, t.side, t.trade_id, t.price, t.qty, t.source) == \
           ("perp", "BTCUSDT", "buy", "abc-1", 46419.1, 0.01, "ws")
    assert t.event_ts == ms_to_dt(1797743674895)


def test_parse_kline_only_confirmed():
    k = {"start": 1797743640000, "end": 1797743699999, "interval": "1", "open": "1", "close": "2",
         "high": "3", "low": "0.5", "volume": "10", "turnover": "15", "timestamp": 1797743699999}
    open_msg = json.dumps({"topic": "kline.1.ETHUSDT", "data": [{**k, "confirm": False}]})
    closed_msg = json.dumps({"topic": "kline.1.ETHUSDT", "data": [{**k, "confirm": True}]})
    assert C.parse(SPOT, open_msg, NOW) == []
    [kl] = C.parse(SPOT, closed_msg, NOW)
    assert (kl.symbol, kl.market, kl.open, kl.close, kl.quote_volume) == ("ETHUSDT", "spot", 1, 2, 15)


def test_parse_control_messages_ignored():
    for m in ({"success": True, "ret_msg": "pong", "op": "ping"},
              {"op": "pong", "args": ["1"]},
              {"success": True, "op": "subscribe", "req_id": "spot-0"},
              {"success": False, "op": "subscribe", "ret_msg": "bad symbol"}):
        assert C.parse(SPOT, json.dumps(m), NOW) == []


def test_archive_urls():
    d = datetime(2026, 12, 18).date()
    assert C.archive_url("perp", "BTCUSDT", d).endswith("/trading/BTCUSDT/BTCUSDT2026-12-18.csv.gz")
    assert C.archive_url("spot", "BTCUSDT", d).endswith("/spot/BTCUSDT/BTCUSDT_2026-12-18.csv.gz")


def test_archive_days_spans_midnight():
    s = datetime(2026, 12, 18, 23, 59, tzinfo=timezone.utc)
    assert len(archive_days(s, s + timedelta(minutes=2))) == 2


# ---------------------------------------------------------------- gap tracker
class FakeDB:
    def __init__(self):
        self.gaps = []

    async def record_gap(self, pool, key, start, end, reason, status="pending", detail=None):
        self.gaps.append((key, start, end, reason, status))
        return len(self.gaps)


def trade(ts, symbol="BTCUSDT"):
    return Trade("bybit", "perp", symbol, "x", ts, ts, 1.0, 1.0, "buy", "ws")


def kline(open_time):
    return Kline("bybit", "perp", "BTCUSDT", "1m", open_time, open_time, 1, 1, 1, 1, 1, 1,
                 open_time, "ws")


@pytest.fixture
def tracker(monkeypatch):
    fake = FakeDB()
    monkeypatch.setattr(gaps_mod, "db", fake)
    monkeypatch.setattr(gaps_mod, "utcnow", lambda: NOW)
    return GapTracker(None, asyncio.Event()), fake


def test_gap_after_reconnect_only(tracker):
    async def run():
        tr, fake = tracker
        t0 = NOW - timedelta(minutes=5)
        tr.observe(trade(t0))                         # first ever: no history, no gap
        tr.observe(trade(t0 + timedelta(minutes=2)))  # quiet period, still connected: no gap
        tr.on_disconnect(PERP)
        tr.observe(trade(t0 + timedelta(minutes=3)))  # first after reconnect -> gap
        tr.observe(trade(t0 + timedelta(minutes=4)))
        await asyncio.sleep(0)
        assert len(fake.gaps) == 1
        key, s, e, reason, status = fake.gaps[0]
        assert (s, e, reason, status) == (t0 + timedelta(minutes=2), t0 + timedelta(minutes=3),
                                          "reconnect", "pending")
    asyncio.run(run())


def test_kline_gap_and_no_gap(tracker):
    async def run():
        tr, fake = tracker
        m = NOW.replace(second=0) - timedelta(minutes=10)
        tr.observe(kline(m))
        tr.on_disconnect(PERP)
        tr.observe(kline(m + timedelta(minutes=1)))   # next minute: nothing missed
        tr.on_disconnect(PERP)
        tr.observe(kline(m + timedelta(minutes=4)))   # minutes +2, +3 missing
        await asyncio.sleep(0)
        assert [(g[1], g[2]) for g in fake.gaps] == [(m + timedelta(minutes=2), m + timedelta(minutes=4))]
    asyncio.run(run())


def test_old_startup_gap_is_skipped(tracker):
    async def run():
        tr, fake = tracker
        key = StreamKey("bybit", "perp", "BTCUSDT", "trades")
        tr.last[key] = NOW - timedelta(days=200)
        tr.awaiting[key] = "startup"
        tr.observe(trade(NOW))
        await asyncio.sleep(0)
        assert fake.gaps[0][3:] == ("startup", "skipped")
    asyncio.run(run())


# ---------------------------------------------------------------- archive -> bars
def test_bars_from_archive_perp(tmp_path):
    base = 1797552000  # 2026-12-18 00:00 UTC
    lines = ["timestamp,symbol,side,size,price,tickDirection,trdMatchID,grossValue,homeNotional,foreignNotional,RPI",
             f"{base}.1,BTCUSDT,Sell,1,100,MinusTick,a,0,1,100,0",
             f"{base + 30}.5,BTCUSDT,Buy,2,110,PlusTick,b,0,2,220,0",
             f"{base + 59}.9,BTCUSDT,Sell,1,90,MinusTick,c,0,1,90,0",
             f"{base + 60}.0,BTCUSDT,Buy,1,95,PlusTick,d,0,1,95,0",
             f"{base + 200}.0,BTCUSDT,Buy,1,99,PlusTick,e,0,1,99,0"]  # outside the window
    gz = tmp_path / "BTCUSDT2026-12-18.csv.gz"
    gz.write_bytes(gzip.compress("\n".join(lines).encode()))
    lo = datetime.fromtimestamp(base, tz=timezone.utc)
    key = StreamKey("bybit", "perp", "BTCUSDT", "trades")
    rows = RepairWorker._bars_from_archive(C, key, [gz], lo, lo + timedelta(minutes=2))
    assert len(rows) == 2
    b = rows[0]
    # open high low close volume quote buy_vol buy_quote sell_vol sell_quote count source
    assert b[3] == lo
    assert b[4:] == (100, 110, 90, 90, 4, 410, 2, 220, 2, 190, 3, "archive")
    assert rows[1][4:8] == (95, 95, 95, 95)


def test_bars_from_archive_spot(tmp_path):
    base = 1797552000000
    lines = ["id,timestamp,price,volume,side,rpi",
             f"1,{base + 5},10,1,sell,0", f"2,{base + 6},12,1,buy,0"]
    gz = tmp_path / "BTCUSDT_2026-12-18.csv.gz"
    gz.write_bytes(gzip.compress("\n".join(lines).encode()))
    lo = ms_to_dt(base)
    key = StreamKey("bybit", "spot", "BTCUSDT", "trades")
    [b] = RepairWorker._bars_from_archive(C, key, [gz], lo, lo + timedelta(minutes=1))
    assert b[4:] == (10, 12, 10, 12, 2, 22, 1, 12, 1, 10, 2, "archive")
