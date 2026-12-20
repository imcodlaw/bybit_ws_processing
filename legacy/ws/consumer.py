import asyncio
import datetime
import json
import polars as pl
import numpy as np
import aiohttp
from config import KLINES_SYMBOLS, TRADES_SYMBOLS
from logging_config import logger
from tasks.backfiller import gap_detector
from utils.utils import ts_to_utc

"""
basicall a worker to do the following jobs :
- for trades data, it accumulates data to do batch processing every 5 seconds and also to check long gap period of data
which later will trigger the backfilling logic
- for klines data, it only processes the first and last update of klines data for each coins
"""
async def consumer_worker(message_queue, trades_queue, klines_queue, backfill_queue):
    first_timestamp = {}
    klines_list_first = []
    klines_list_update = []
    trade_list = []
    last_push_time = 0
    latest_timestamp_dict = {'spot' : dict(zip(TRADES_SYMBOLS, np.repeat(int(datetime.datetime.now().timestamp()*1000), len(TRADES_SYMBOLS)).tolist())), 
                             'linear' : dict(zip(TRADES_SYMBOLS, np.repeat(int(datetime.datetime.now().timestamp()*1000), len(TRADES_SYMBOLS)).tolist()))}

    while True:
        message = await message_queue.get()
        try:
            first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time, latest_timestamp_dict = \
                await route_message(message, 
                                    first_timestamp, 
                                    klines_queue, 
                                    klines_list_first, 
                                    klines_list_update,
                                    trades_queue, 
                                    trade_list, 
                                    last_push_time,
                                    latest_timestamp_dict,
                                    backfill_queue)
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
                        last_push_time,
                        latest_timestamp_dict,
                        backfill_queue):
    try:
        data = json.loads(message)

        if "op" in data or "success" in data:
            return first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time, latest_timestamp_dict

        topic = data.get("topic", "")

        if topic.startswith("publicTrade"):
            symbol, current_timestamp, last_recorded_timestamp, category = await gap_detector(data, latest_timestamp_dict)
            timegap = current_timestamp - last_recorded_timestamp

            if timegap > 60000 :
                backfill_queue.put(
                    {'category' : category,
                     'symbol' : symbol,
                     'from_ts' : last_recorded_timestamp,
                     'to_ts' : current_timestamp
                     })
            
            latest_timestamp_dict[category][symbol] = current_timestamp

            trades = data.get("data", [])
            trades = [
                (datetime.datetime.now(datetime.timezone.utc),) +
                # tuple(trade.values())[:7]
                (
                    ts_to_utc(trade.get("T")),
                    trade.get("s"),
                    trade.get("S"),
                    float(trade.get("v")),
                    float(trade.get("p")),
                    trade.get("L", "None"),
                    trade.get("i"),
                    category,
                )
                for trade in trades
                ]
            trade_list.extend(trades)
            current_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp())

            if (current_ts % 5 == 0) and current_ts > last_push_time:
                await trades_queue.put(list(trade_list))
                logger.info(f"{category} trades batch pushed: {len(trade_list)}")
                trade_list.clear()
                last_push_time = current_ts

        elif topic.startswith("kline"):
            symbol = topic.split(".")[-1]
            kline_data = data.get("data")[0]
            category = data.get("category", "None")

            if not kline_data.get("confirm"):
                if symbol not in first_timestamp:
                    klines_list_first.append((symbol,) + 
                                             (ts_to_utc(kline_data["start"]),
                                              ts_to_utc(kline_data["end"]),
                                              kline_data["interval"],
                                              float(kline_data["open"]),
                                              float(kline_data["close"]),
                                              float(kline_data["high"]),
                                              float(kline_data["low"]),
                                              float(kline_data["volume"]),
                                              float(kline_data["turnover"]),
                                              kline_data["confirm"],
                                              category,
                                              ts_to_utc(kline_data["timestamp"])
                                              )
                                              )
                    
                    first_timestamp[symbol] = kline_data.get("start")

            else:
                klines_list_update.append((symbol,) + 
                                          (ts_to_utc(kline_data["start"]),
                                           ts_to_utc(kline_data["end"]),
                                           kline_data["interval"],
                                           float(kline_data["open"]),
                                           float(kline_data["close"]),
                                           float(kline_data["high"]),
                                           float(kline_data["low"]),
                                           float(kline_data["volume"]),
                                           float(kline_data["turnover"]),
                                           kline_data["confirm"],
                                           category,
                                           ts_to_utc(kline_data["timestamp"])
                                           )
                                           )
                first_timestamp.pop(symbol, None)

            if klines_list_first and len(pl.DataFrame(np.array(klines_list_first))["column_0"].unique()) >= len(KLINES_SYMBOLS):
                await klines_queue.put(list(klines_list_first))
                klines_list_first.clear()

            if klines_list_update and len(pl.DataFrame(np.array(klines_list_update))["column_0"].unique()) >= len(KLINES_SYMBOLS):
                await klines_queue.put(list(klines_list_update))
                klines_list_update.clear()

    except Exception as e:
        logger.error(f"Error routing message: {e}")

    return first_timestamp, klines_list_first, klines_list_update, trade_list, last_push_time, latest_timestamp_dict