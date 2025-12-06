import asyncio
import datetime
import polars as pl
import numpy as np
import aiosqlite
from bybit_ws.config import KLINE_DB_FILE, KLINES_SYMBOLS
from logging_config import logger
from bybit_ws.ws.consumer import klines_queue


async def process_klines(db_pool, klines_queue):
    logger.info("process_klines started")
    # async with aiosqlite.connect(KLINE_DB_FILE) as conn:
    try:
        while True:
            klines = await klines_queue.get()
            logger.info(f"klines from process_klines : {klines}")

            if klines[0][-2] is False:  # open klines
                timestamp = datetime.datetime.now(datetime.timezone.utc).timestamp()
                query = """ 
                    INSERT INTO bybit_klines 
                    (symbol, opentime, closetime, interval, openprice, closeprice, highprice, lowprice, 
                        volume, quotevolume, confirm, timestamp)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                """
                await db_pool.executemany(query, klines)
                await db_pool.commit()
                logger.info(f"saved open klines : {klines}")

            else:  # closed klines
                query = """
                    UPDATE bybit_klines
                    SET closeprice = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    highprice = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    lowprice = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    volume = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    quotevolume = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    confirm = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END,
                    timestamp = CASE 
                        WHEN symbol = 'BTCUSDT' THEN ?
                        WHEN symbol = 'ETHUSDT' THEN ?
                        WHEN symbol = 'SOLUSDT' THEN ?
                        WHEN symbol = 'SUIUSDT' THEN ? END
                    WHERE opentime = ?;
                """
                df = pl.DataFrame(np.array(klines)).sort(by="column_0")
                opentime = min(df["column_1"].to_list())
                closeprice = df["column_5"].to_list()
                highprice = df["column_6"].to_list()
                lowprice = df["column_7"].to_list()
                volume = df["column_8"].to_list()
                quotevolume = df["column_9"].to_list()
                confirm = df["column_10"].to_list()
                timestamp_col = df["column_11"].to_list()

                params = [
                    (
                        closeprice[0], closeprice[1], closeprice[2], closeprice[3],
                        highprice[0], highprice[1], highprice[2], highprice[3],
                        lowprice[0], lowprice[1], lowprice[2], lowprice[3],
                        volume[0], volume[1], volume[2], volume[3],
                        quotevolume[0], quotevolume[1], quotevolume[2], quotevolume[3],
                        confirm[0], confirm[1], confirm[2], confirm[3],
                        timestamp_col[0], timestamp_col[1], timestamp_col[2], timestamp_col[3],
                        opentime
                    )
                ]
                await db_pool.executemany(query, params)
                await db_pool.commit()
                logger.info(f"saved closed klines : {params}")
            await asyncio.sleep(0.1)

    except Exception as e:
        logger.error(f"Error saving klines: {e}")
    finally:
        await db_pool.close()
