import asyncio
from logging_config import logger


async def process_trades(db_pool, 
                         trade_list_lock, 
                         trades_list) :
    """Insert trades into DB"""
    logger.info("process_trades started")
    try:
        while True:
            async with trade_list_lock:
                if trades_list:
                    try:
                        query = """INSERT INTO bybit_trades 
                                   (current_timestamp, timestamp, symbol, side, volume, price, direction, transaction_id)
                                   VALUES(?,?,?,?,?,?,?,?)"""
                        await db_pool.executemany(query, trades_list)
                        await db_pool.commit()
                        logger.info(f"Saved {len(trades_list)} trades")
                        trades_list.clear()
                    except Exception as e:
                        logger.error(f"Error saving trades: {e}")
                        await asyncio.sleep(1)
            await asyncio.sleep(0.1)

    except asyncio.CancelledError:
        logger.info("process_trades task cancelled")
        raise
    finally:
        logger.info("process_trades shutting down")


async def delete_trades(db_pool):
    """Delete old trades in batches"""
    logger.info("delete_trades started")
    while True:
        try:
            async with db_pool.execute("SELECT max(timestamp), min(timestamp) FROM bybit_trades") as cursor:
                row = await cursor.fetchone()
                max_timestamp, min_timestamp = row if row else (None, None)

            if max_timestamp and min_timestamp and (max_timestamp - min_timestamp) >= 9000000:
                async with db_pool.execute(
                    "DELETE FROM bybit_trades WHERE timestamp < ?",
                    (max_timestamp - 9000000,)
                ):
                    await db_pool.commit()
                    logger.info("Cleared old trades from db")

        except Exception as e:
            logger.error(f"Error clearing trades: {e}")
            await asyncio.sleep(10)

        await asyncio.sleep(1800)  # Run every 30 minutes
