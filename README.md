# Crypto market data pipeline

Streams live trades and 1-minute candles from Bybit into TimescaleDB, and **finds and repairs its own gaps**
when a connection drops or the process restarts.

- **Self-repairing:** every gap is logged, then filled from the exchange's REST API or, failing that, its daily archive files. Gaps older than 3 days are only logged.
- **Safe shutdown:** pending data is written before the process exits.
- **Built to extend:** each exchange is one connector. Bybit spot and perpetuals work today; others can be added without changing the core.

Built with Python (asyncio), websockets, asyncpg, polars and TimescaleDB.

## Run

Tested with Python 3.12. You also need a PostgreSQL database with the TimescaleDB extension.

```bash
git clone https://github.com/imcodlaw/bybit_ws_processing.git
cd bybit_ws_processing
pip install -r requirements.txt pytest

python -m pytest tests      # offline tests, no database or network needed
python main.py              # start streaming; Ctrl+C shuts down cleanly
```

Before starting `main.py`, create a file called `.env` with your database settings:

```
DB_USER=...
DB_PASSWORD=...
DB_NAME=marketdata
DB_HOST=localhost
DB_PORT=5432
```

Tables are created automatically at startup. Symbols, timeouts and the log location (`LOG_FILE`) are in `config/settings.py`;
change `LOG_FILE` to a folder you can write to.

## Layout

```
main.py                 wires everything together, bar refresher, shutdown
config/settings.py      symbols, URLs, timeouts, batch sizes, repair limits
connectors/base.py      the interface an exchange implements
connectors/bybit.py     Bybit: WS subscribe/heartbeat/parse, REST klines & trades, archives
core/models.py          exchange-neutral Trade / Kline / StreamKey
core/ws_runner.py       one connection: reconnect w/ backoff, heartbeat, stale-feed watchdog
core/batch_writer.py    bounded queue -> batched inserts, retries, dead-letter for bad rows
core/gaps.py            detects holes after reconnect/restart -> ingest_gaps
repair/worker.py        fills holes: REST now, daily archive next day
storage/schema.sql      tables, hypertables, retention/compression, refresh_trades_1m()
storage/db.py           all SQL
storage/migrate_legacy.py  one-off copy of the old bybit_* tables
legacy/                 the previous implementation, kept for reference
```

## Tables

| table | contents | kept |
|---|---|---|
| `trades` | raw trades (`event_ts` = exchange time, `received_ts` = our time, `side` = taker side) | 3–4 h (retention policy, 1 h chunks) |
| `trades_1m` | 1-minute bars from trades: OHLC, volume, quote volume, taker buy/sell volume, count | forever, compressed after 7 days |
| `klines` | exchange 1m candles (closed only) | forever, compressed after 7 days |
| `ingest_gaps` | every detected hole and how it was handled | forever |

`trades_1m.source`: `live` (built from raw trades), `archive` (rebuilt from the exchange's
daily file after a gap), `legacy` (migrated from the old `bybit_trades`).

Note: bar OHLC comes from actual trades in the minute. Bybit klines set a candle's open
to the previous close, so `klines.open/high/low` can differ slightly from `trades_1m`.

## How disconnects are handled

1. **Detect.** The watchdog drops a connection after 30 s of silence; any error also drops it.
   The runner reconnects (1 s, 2 s, 4 s … max 30 s, with jitter) and resubscribes.
2. **Measure.** On the first message of each stream after a reconnect or restart, the gap
   tracker compares it with the last data seen (in memory, or in the DB after a restart)
   and writes the hole to `ingest_gaps`.
3. **Repair.**
   - klines: re-fetched from REST, complete.
   - trades: immediately from REST `recent-trade` (Bybit: last 1000 perp / 60 spot trades).
     If that reaches back past the hole, it is filled with real trades. If not, the bars
     for the affected minutes are rebuilt from Bybit's daily archive once it is published
     (next day, retried hourly).
   - Holes older than `MAX_REPAIR_AGE` (3 days) are recorded as `skipped`.
4. If any component crashes, the process exits non-zero; run it under pm2/systemd so it
   restarts, and the restart's gap gets repaired the same way.

Useful queries:

```sql
SELECT id, market, symbol, stream, gap_start, gap_end, status, detail
FROM ingest_gaps ORDER BY id DESC LIMIT 20;

SELECT * FROM trades_1m WHERE symbol = 'BTCUSDT' AND market = 'perp'
ORDER BY bucket DESC LIMIT 10;
```

## Adding an exchange

Implement `connectors/base.py:Connector` (ws_specs, subscribe_messages, heartbeat_message,
parse, fetch_klines, fetch_recent_trades, archive_url, read_archive), add its settings to
`config/settings.py`, and add it to the `connectors` list in `main.py`.
