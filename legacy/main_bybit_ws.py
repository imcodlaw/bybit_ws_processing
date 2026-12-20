import asyncio
from db.connection import create_db_pool
from db.trades import process_trades, delete_trades
from db.klines import process_klines
from ws.handler import WebSocketHandler
from ws.consumer import consumer_worker
from tasks.trades_consumer import consume_trades
from tasks.klines_aggregator import produce_raw_klines_from_db, aggregate_klines
from tasks.trades_aggregator import produce_raw_trades_from_db, aggregate_trades
from config import BYBIT_KLINES_DB_PATH, BYBIT_RAW_TRADES_DB_PATH, BYBIT_AGG_TRADES_DB_PATH, SYMBOL1, SYMBOL2, KLINES_SYMBOLS, TRADES_SYMBOLS
# from bybit_ws.db.klines import process_klines
from utils.signals import setup_signal_handlers
from logging_config import logger


async def main():
    pool = await create_db_pool()
    # raw_trades_db_pool = await create_db_pool(BYBIT_RAW_TRADES_DB_PATH) # db pool just to push trades data into raw trades table
    # agg_trades_db_pool = await create_db_pool(BYBIT_AGG_TRADES_DB_PATH)

    # raw_klines_db_pool = await create_db_pool(BYBIT_KLINES_DB_PATH) # db pool just to push klines data into raw trades table
    # agg_klines_db_pool = await create_db_pool(BYBIT_KLINES_DB_PATH)

    spot_ob_message_queue, spot_trades_message_queue = asyncio.Queue(), asyncio.Queue()
    perps_ob_message_queue, perps_trades_message_queue = asyncio.Queue(), asyncio.Queue()

    spot_raw_klines_queue, spot_batch_trades_queue = asyncio.Queue(), asyncio.Queue()
    perps_raw_klines_queue, perps_batch_trades_queue = asyncio.Queue(), asyncio.Queue()
    backfill_queue = asyncio.Queue()

    agg_klines_queue, agg_trades_queue = asyncio.Queue(), asyncio.Queue()
    
    spot_trade_list_lock, perps_trade_list_lock = asyncio.Lock(), asyncio.Lock()
    spot_trades_list, perps_trades_list = [], []
    symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "SUIUSDT"]

    spot_non_ob = WebSocketHandler(spot_trades_message_queue, 'spot', False, symbols)
    perps_non_ob = WebSocketHandler(perps_trades_message_queue, 'linear', False, symbols)

    tasks = [
        # websocket handler and retrying connection logic
        # orderbook handler
        # asyncio.create_task(WebSocketHandler(spot_ob_message_queue, category = 'spot', is_depth = True)), 
        # asyncio.create_task(WebSocketHandler(perps_ob_message_queue, category = 'linear', is_depth = True)), 

        # trades & klines handler
        asyncio.create_task(spot_non_ob.websocket_handler()),
        asyncio.create_task(perps_non_ob.websocket_handler()),

        # data distribution
        asyncio.create_task(consumer_worker(spot_trades_message_queue, spot_batch_trades_queue, spot_raw_klines_queue, backfill_queue)), # data distributor (checking if its klines or trades) and batch processing
        asyncio.create_task(consumer_worker(perps_trades_message_queue, perps_batch_trades_queue, perps_raw_klines_queue, backfill_queue)), # data distributor (checking if its klines or trades) and batch processing

        # asyncio.create_task(consume_trades(spot_batch_trades_queue, spot_trade_list_lock, spot_trades_list)), # putting trades into the queue
        # asyncio.create_task(consume_trades(perps_batch_trades_queue, perps_trade_list_lock, perps_trades_list)), # putting trades into the queue

        asyncio.create_task(process_trades(pool, spot_batch_trades_queue)), # getting trades from queue and putting into raw trades db
        asyncio.create_task(process_trades(pool, perps_batch_trades_queue)),


        asyncio.create_task(process_klines(pool, spot_raw_klines_queue)), # getting klines from queue and putting into klines db
        asyncio.create_task(process_klines(pool, perps_raw_klines_queue)) # getting klines from queue and putting into klines db

        # # aggregation and feature extractions
        # asyncio.create_task(produce_raw_trades_from_db(agg_trades_queue, raw_trades_db_pool)), # pulling raw trades to be processed 
        # asyncio.create_task(aggregate_trades(agg_trades_queue, agg_trades_db_pool)), # aggregating and generating several features from trades data

        # asyncio.create_task(produce_raw_klines_from_db(agg_klines_queue, raw_klines_db_pool)), # pulling raw klines to be processed 
        # asyncio.create_task(aggregate_klines(agg_klines_queue, agg_klines_db_pool, symbols)), # aggregating and generating several features from klines data


        # # db
        # asyncio.create_task(delete_trades(raw_trades_db_pool)) # delete trades data regularly to prevent storage issue
    ]

    try:
        await asyncio.gather(*tasks)
    finally:
        await pool.close()


if __name__ == "__main__":
    logger.info(f"Starting Bybit WebSocket stream for public and klines data")
    setup_signal_handlers()
    asyncio.run(main())
