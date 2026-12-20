from datetime import datetime, timezone

def ts_to_utc(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)