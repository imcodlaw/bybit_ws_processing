"""All runtime settings in one place. Database credentials come from .env."""
import os
from datetime import timedelta
from pathlib import Path

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_DIR / ".env")

# ---------------------------------------------------------------- database
DB = dict(
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME"),
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", 5432)),
)

# ---------------------------------------------------------------- exchanges
# market -> symbols. Markets are exchange-neutral: 'spot' | 'perp'.
BYBIT = dict(
    markets={
        "spot": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "SUIUSDT"],
        "perp": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "SUIUSDT"],
    },
    ws_url="wss://stream.bybit.com/v5/public",
    rest_url="https://api.bybit.com/v5/market",
    archive_url="https://public.bybit.com",
)

# ---------------------------------------------------------------- websocket
HEARTBEAT_INTERVAL = 20          # s, app-level ping (Bybit asks for one every 20 s)
STALE_AFTER = 30                 # s without any message -> treat connection as dead and reconnect
RECONNECT_BACKOFF_MAX = 30       # s
STABLE_CONNECTION = 60           # s connected before the backoff resets

# ---------------------------------------------------------------- writers
FLUSH_INTERVAL = 1.0             # s
FLUSH_MAX_ROWS = 5000
WRITER_QUEUE_MAX = 200_000       # when full, the WS reader blocks -> stale -> reconnect -> gap gets repaired

# ---------------------------------------------------------------- bars / gaps
BAR_REFRESH_LOOKBACK = timedelta(minutes=10)   # trades_1m is rebuilt for this window every minute
BAR_REFRESH_DELAY = 3                          # s after each minute boundary
MAX_REPAIR_AGE = timedelta(days=3)             # older gaps are recorded as 'skipped', not repaired
ARCHIVE_RETRY = timedelta(hours=1)             # how often to look for a daily archive that isn't out yet
ARCHIVE_GIVE_UP = timedelta(days=4)            # after this, an archive gap is marked 'failed'

# ---------------------------------------------------------------- logging
LOG_FILE = Path("/root/logs/bybit_ws.log")
