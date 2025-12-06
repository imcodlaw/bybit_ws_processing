import asyncio
from bybit_ws.config import KLINES_SYMBOLS, TRADES_SYMBOLS
from bybit_ws.db.connection import create_db_pool
from bybit_ws.db.trades import process_trades, delete_trades
from bybit_ws.db.klines import process_klines
from bybit_ws.ws.handler import websocket_handler
from bybit_ws.ws.consumer import consumer_worker
from bybit_ws.tasks.trades_consumer import consume_trades
from bybit_ws.tasks.klines_aggregator import produce_raw_klines_from_db, aggregate_klines
from bybit_ws.tasks.trades_aggregator import produce_raw_trades_from_db, aggregate_trades
from config import BYBIT_KLINES_DB_PATH, BYBIT_RAW_TRADES_DB_PATH, BYBIT_AGG_TRADES_DB_PATH, SYMBOL1, SYMBOL2
# from bybit_ws.db.klines import process_klines
from utils.signals import setup_signal_handlers
from bybit_ws.logging_config import logger


async def main():
    raw_trades_db_pool = await create_db_pool(BYBIT_RAW_TRADES_DB_PATH) # db pool just to push trades data into raw trades table
    agg_trades_db_pool = await create_db_pool(BYBIT_AGG_TRADES_DB_PATH)

    raw_klines_db_pool = await create_db_pool(BYBIT_KLINES_DB_PATH) # db pool just to push klines data into raw trades table
    agg_klines_db_pool = await create_db_pool(BYBIT_KLINES_DB_PATH)

    message_queue = asyncio.Queue()
    raw_klines_queue, raw_trades_queue = asyncio.Queue(), asyncio.Queue()
    agg_klines_queue, agg_trades_queue = asyncio.Queue(), asyncio.Queue()
    
    trade_list_lock = asyncio.Lock()
    trades_list = []
    symbols = [SYMBOL1, SYMBOL2]

    tasks = [
        # websocket handler and retrying connection logic
        asyncio.create_task(websocket_handler(message_queue)), 

        # data distribution
        asyncio.create_task(consumer_worker(message_queue, raw_trades_queue, raw_klines_queue)), # data distributor (checking if its klines or trades) and batch processing
        asyncio.create_task(consume_trades(raw_trades_queue, trade_list_lock, trades_list)), # putting trades into the queue
        asyncio.create_task(process_trades(raw_trades_db_pool, trade_list_lock, trades_list)), # getting trades from queue and putting into raw trades db
        asyncio.create_task(process_klines(raw_klines_db_pool, raw_klines_queue)), # getting klines from queue and putting into klines db

        # aggregation and feature extractions
        asyncio.create_task(produce_raw_trades_from_db(agg_trades_queue, raw_trades_db_pool)), # pulling raw trades to be processed 
        asyncio.create_task(aggregate_trades(agg_trades_queue, agg_trades_db_pool)), # aggregating and generating several features

        asyncio.create_task(produce_raw_klines_from_db(agg_klines_queue, raw_klines_db_pool)), # pulling raw klines to be processed 
        asyncio.create_task(aggregate_klines(agg_klines_queue, agg_klines_db_pool, symbols)), # aggregating and generating several features


        # db
        asyncio.create_task(delete_trades(raw_trades_db_pool)) # delete trades data regularly to prevent storage issue
    ]

    try:
        await asyncio.gather(*tasks)
    finally:
        await raw_trades_db_pool.close()
        await raw_klines_db_pool.close()
        await agg_trades_db_pool.close()
        await agg_klines_db_pool.close()


if __name__ == "__main__":
    logger.info(f"Starting Bybit WebSocket stream for public and klines data")
    setup_signal_handlers()
    asyncio.run(main())
