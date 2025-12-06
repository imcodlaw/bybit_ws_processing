import logging
import os
from logging.handlers import RotatingFileHandler

log_file = "/root/logs/bybit_ws.log"
os.makedirs(os.path.dirname(log_file), exist_ok=True)

if os.path.exists(log_file):
    os.remove(log_file)

handler = RotatingFileHandler(log_file, maxBytes=10_000_000, backupCount=2)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)

logger = logging.getLogger("bybit_ws")
logger.setLevel(logging.INFO)
logger.addHandler(handler)
