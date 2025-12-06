import signal
import asyncio
from logging_config import logger


def handle_exit_signal(signum, frame):
    logger.info("Exiting...")
    asyncio.get_event_loop().stop()


def setup_signal_handlers():
    signal.signal(signal.SIGINT, handle_exit_signal)
    signal.signal(signal.SIGTERM, handle_exit_signal)
