import asyncio
import datetime
import json
import polars as pl
import numpy as np
from config import KLINES_SYMBOLS
from logging_config import logger

# klines_queue = asyncio.Queue()
# trades_queue = asyncio.Queue()
trade_list_lock = asyncio.Lock()
trades_list = []


async def consumer_worker(message_queue, trades_queue, klines_queue):
    first_timestamp = {}
    klines_list_first = []
    klines_list_update = []
    trade_list = []
    last_push_time = 0

    while True:
        message = await message_queue.get()
        try:
            first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time = \
                await route_message(message, 
                                    first_timestamp, 
                                    klines_queue, 
                                    klines_list_first, 
                                    klines_list_update,
                                    trades_queue, 
                                    trade_list, 
                                    last_push_time)
        except Exception as e:
            logger.error(f"Error processing message: {e}")
        finally:
            message_queue.task_done()


async def route_message(message, 
                        first_timestamp, 
                        klines_queue,
                        klines_list_first, 
                        klines_list_update, 
                        trades_queue,
                        trade_list, 
                        last_push_time):
    try:
        data = json.loads(message)

        if "op" in data or "success" in data:
            return first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time

        topic = data.get("topic", "")

        if topic.startswith("publicTrade"):
            trades = data.get("data", [])
            trades = [
                (datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000,) +
                tuple(trade.values())[:7]
                for trade in trades
            ]
            trade_list.extend(trades)
            current_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp())

            if (current_ts % 5 == 0) and current_ts > last_push_time:
                await trades_queue.put(list(trade_list))
                logger.info(f"Trades batch pushed: {len(trade_list)}")
                trade_list.clear()
                last_push_time = current_ts

        elif topic.startswith("kline"):
            symbol = data.get("topic").split(".")[-1]
            kline_data = data.get("data")[0]

            if not kline_data.get("confirm"):
                if symbol not in first_timestamp:
                    klines_list_first.append((symbol,) + tuple(kline_data.values()))
                    first_timestamp[symbol] = kline_data.get("start")
            else:
                klines_list_update.append((symbol,) + tuple(kline_data.values()))
                first_timestamp.pop(symbol, None)

            if klines_list_first and len(pl.DataFrame(np.array(klines_list_first))["column_0"].unique()) >= len(KLINES_SYMBOLS):
                await klines_queue.put(list(klines_list_first))
                klines_list_first.clear()

            if klines_list_update and len(pl.DataFrame(np.array(klines_list_update))["column_0"].unique()) >= len(KLINES_SYMBOLS):
                await klines_queue.put(list(klines_list_update))
                klines_list_update.clear()

    except Exception as e:
        logger.error(f"Error routing message: {e}")

    return first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time
