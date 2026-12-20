import aiohttp
import numpy as np
import asyncio
from config import TRADES_SYMBOLS
from tasks.rest_api_fetch import fetch_coin_trade

async def gap_detector(data, latest_timestamp_dict) :
    # initializing the timestamp dict that stores the previous timestamp from the previous message
    """
    latest_timestamp_dict = {'spot' : dict(zip(TRADES_SYMBOLS, np.repeat(0, len(TRADES_SYMBOLS)).tolist())), 
                             'linear' : dict(zip(TRADES_SYMBOLS, np.repeat(0, len(TRADES_SYMBOLS)).tolist()))}
    """

    symbol, current_timestamp, category = await ws_info_extractor(data)
    last_recorded_timestamp = int(latest_timestamp_dict[category][symbol])
    return symbol, current_timestamp, last_recorded_timestamp, category

async def repair_backfill(category, symbol) :

    async with aiohttp.ClientSession() as session:
        tasks = [
            fetch_coin_trade(session, category, symbol, 1000)
            ]
        results = await asyncio.gather(*tasks, return_exceptions=False)
        return results

async def ws_info_extractor(data) :
    # basically a helper to get the coin and latest timestamp from a given message
    timestamp = int(data.get("ts", 0))
    symbol = (data.get("topic")).split(".")[-1]
    category = data.get("category")
    return symbol, timestamp, category

async def backfill_worker(backfill_queue):
    while True:
        task = await backfill_queue.get()
        from_ts, to_ts = task["from_ts"], task["to_ts"]
        await repair_backfill(
            task["category"],
            task["symbol"]
            )
        backfill_queue.task_done()