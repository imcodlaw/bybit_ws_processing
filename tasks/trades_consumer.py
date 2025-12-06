import asyncio
from logging_config import logger
# from bybit_ws.ws.consumer import trades_queue, trade_list_lock, trades_list

# putting every trades update into trades_queue
async def consume_trades(trades_queue, trade_list_lock, trades_list):
    logger.info("consume_trades started")
    while True:
        try:
            trade = await asyncio.wait_for(trades_queue.get(), timeout=0.001)
            async with trade_list_lock:
                trades_list.extend(trade)
                logger.info(f"Fetched trades batch: {len(trade)}")
            trades_queue.task_done()
        except asyncio.TimeoutError:
            pass
        await asyncio.sleep(0.1)
