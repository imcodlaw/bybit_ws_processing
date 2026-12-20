import asyncio
import datetime
import polars as pl
import numpy as np
import aiosqlite
from config import KLINES_SYMBOLS
from logging_config import logger
from db.connection import push_to_db
# from ws.consumer import klines_queue


async def process_klines(pool, klines_queue):
    logger.info("process_klines started")
    # async with aiosqlite.connect(KLINE_DB_FILE) as conn:
    try:
        while True:
            klines = await klines_queue.get()
            if klines[0][-3] is False:  # open klines
                query = """ 
                INSERT INTO bybit_klines 
                (symbol, opentime, closetime, interval, openprice, closeprice, highprice, lowprice, volume, quotevolume, confirm, category, ts, event_ts)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """
                klines = [tuple(row) + (datetime.datetime.now(datetime.timezone.utc),) for row in klines]
                await push_to_db(pool, query, klines)
                # await pool.executemany(query, klines)
                # await pool.commit()
                logger.info(f"saved open klines : {klines}")

            else:  # closed klines
                query = """
                INSERT INTO bybit_klines (
                symbol,
                opentime,
                closeprice,
                highprice,
                lowprice,
                volume,
                quotevolume,
                confirm,
                category,
                ts
                )
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                ON CONFLICT (symbol, category, opentime)
                DO UPDATE SET
                closeprice = EXCLUDED.closeprice,
                highprice = EXCLUDED.highprice,
                lowprice = EXCLUDED.lowprice,
                volume = EXCLUDED.volume,
                quotevolume = EXCLUDED.quotevolume,
                confirm = EXCLUDED.confirm,
                ts = EXCLUDED.ts;
                """
                # query = """
                #     UPDATE bybit_klines
                #     SET closeprice = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     highprice = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     lowprice = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     volume = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     quotevolume = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     confirm = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END,
                #     timestamp = CASE 
                #         WHEN symbol = 'BTCUSDT' THEN ?
                #         WHEN symbol = 'ETHUSDT' THEN ?
                #         WHEN symbol = 'SOLUSDT' THEN ?
                #         WHEN symbol = 'SUIUSDT' THEN ? END
                #     WHERE opentime = ?;
                # """
                df = (
                    pl.DataFrame(np.array(klines))
                    .sort(by="column_0")
                    .rename({
                        "column_0": "symbol",
                        "column_1": "opentime",
                        "column_5": "closeprice",
                        "column_6": "highprice",
                        "column_7": "lowprice",
                        "column_8": "volume",
                        "column_9": "quotevolume",
                        "column_10": "confirm",
                        "column_11": "category",
                        "column_12": "ts"
                        })
                        )
                params = [
                    (
                        row["symbol"],
                        row["opentime"],
                        row["closeprice"],
                        row["highprice"],
                        row["lowprice"],
                        row["volume"],
                        row["quotevolume"],
                        row["confirm"],
                        row["category"],
                        row["ts"],)
                        for row in df.iter_rows(named=True)
                        ]
                # opentime = min(df["column_1"].to_list())
                # closeprice = df["column_5"].to_list()
                # highprice = df["column_6"].to_list()
                # lowprice = df["column_7"].to_list()
                # volume = df["column_8"].to_list()
                # quotevolume = df["column_9"].to_list()
                # confirm = df["column_10"].to_list()
                # timestamp_col = df["column_11"].to_list()

                # params = [
                #     (
                #         closeprice[0], closeprice[1], closeprice[2], closeprice[3],
                #         highprice[0], highprice[1], highprice[2], highprice[3],
                #         lowprice[0], lowprice[1], lowprice[2], lowprice[3],
                #         volume[0], volume[1], volume[2], volume[3],
                #         quotevolume[0], quotevolume[1], quotevolume[2], quotevolume[3],
                #         confirm[0], confirm[1], confirm[2], confirm[3],
                #         timestamp_col[0], timestamp_col[1], timestamp_col[2], timestamp_col[3],
                #         opentime
                #     )
                # ] 
                await push_to_db(pool, query, params)
                # await pool.executemany(query, params)
                # await pool.commit()
                logger.info(f"saved closed klines : {params}")
            await asyncio.sleep(0.1)

    except Exception as e:
        logger.error(f"Error saving klines: {e}")
    finally:
        await pool.close()
