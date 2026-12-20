import asyncio
from logging_config import logger
from db.connection import push_to_db

# older version when still using sqlite
# async def process_trades(pool, 
#                          trade_list_lock, 
#                          trades_list) :
#     """Insert trades into DB"""
#     logger.info("process_trades started")
#     try:
#         while True:
#             async with trade_list_lock:
#                 if trades_list:
#                     try:
#                         query = """INSERT INTO bybit_trades 
#                                    (ts, event_ts, symbol, side, volume, price, direction, transaction_id, category)
#                                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)"""
#                         # await push_to_db(db_pool, query, trades_list)
#                         await push_to_db(pool, query, trades_list)
#                         logger.info(f"Saved {len(trades_list)} trades")
#                         trades_list.clear()
#                     except Exception as e:
#                         logger.error(f"Error saving trades: {e}")
#                         await asyncio.sleep(1)
#             await asyncio.sleep(0.1)

#     except asyncio.CancelledError:
#         logger.info("process_trades task cancelled")
#         raise
#     finally:
#         logger.info("process_trades shutting down")

async def process_trades(pool, trades_queue):
    logger.info("process_trades started")

    query = """
        INSERT INTO bybit_trades 
        (ts, event_ts, symbol, side, volume, price, direction, transaction_id, category)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    """

    try:
        while True:
            trades = await trades_queue.get()  # already a batch

            try:
                # async with pool.acquire() as conn:
                #     async with conn.transaction():
                #         await conn.executemany(query, trades)
                await push_to_db(pool, query, trades)
                logger.info(f"Inserted batch of {len(trades)} trades")

            except Exception as e:
                logger.error(f"DB error: {e}")
                await asyncio.sleep(1)

            finally:
                trades_queue.task_done()

    except asyncio.CancelledError:
        logger.info("process_trades cancelled")
        raise

async def delete_trades(pool):
    """Delete old trades in batches"""
    logger.info("delete_trades started")
    while True:
        try:
            async with pool.execute("SELECT max(timestamp), min(timestamp) FROM bybit_trades") as cursor:
                row = await cursor.fetchone()
                max_timestamp, min_timestamp = row if row else (None, None)

            if max_timestamp and min_timestamp and (max_timestamp - min_timestamp) >= 9000000:
                async with pool.execute(
                    "DELETE FROM bybit_trades WHERE timestamp < ?",
                    (max_timestamp - 9000000,)
                ):
                    await pool.commit()
                    logger.info("Cleared old trades from db")

        except Exception as e:
            logger.error(f"Error clearing trades: {e}")
            await asyncio.sleep(10)

        await asyncio.sleep(1800)  # Run every 30 minutes
