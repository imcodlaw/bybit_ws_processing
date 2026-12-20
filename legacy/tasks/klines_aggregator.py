"""
extracting klines features
"""
from logging_config import logger
import polars as pl
import numpy as np
import datetime
import asyncio
import time

async def push_to_db(db_pool, data, symbols) :
    SYMBOL1, SYMBOL2 = symbols[0], symbols[1]
    query = """ 
            INSERT INTO bybit_agg_klines (
            current_timestamp, 
            opentime, 
            openprice_BTCUSDT, 
            normalized_24h_openprice_BTCUSDT, 
            normalized_1h_openprice_BTCUSDT, 
            openprice_SUIUSDT,
            normalized_24h_openprice_SUIUSDT, 
            normalized_1h_openprice_SUIUSDT, 
            normalized_spread_24h, 
            normalized_spread_1h, 
            abs_normalized_spread_24h, 
            abs_normalized_spread_1h)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            """
    try :
        await db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(agg) for agg in data.to_numpy()])
        await db_pool.commit()
        logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db for coins : {SYMBOL1} and {SYMBOL2}")

    except Exception as e :
        logger.error(f'Error when push_to_db : {e}')

async def process_klines(klines, symbols, agg_klines_db_pool):
    # process klines and extracting relevant features
    SYMBOL1, SYMBOL2 = symbols[0], symbols[1]
    try:
        # --- 1. Convert to DataFrame ---
        df = (
            pl.DataFrame(np.array(klines), schema=["symbol", "opentime", "openprice"])
            .with_columns(pl.col("openprice").cast(pl.Float64))
        )

        # --- 2. Compute normalized prices ---
        df = df.with_columns([
            (
                (pl.col("openprice") - pl.col("openprice").rolling_mean(1440).shift(1).over("symbol"))
                / pl.col("openprice").rolling_std(1440).shift(1).over("symbol")
            ).alias("normalized_24h_openprice"),
            (
                (pl.col("openprice") - pl.col("openprice").rolling_mean(60).shift(1).over("symbol"))
                / pl.col("openprice").rolling_std(60).shift(1).over("symbol")
            ).alias("normalized_1h_openprice")
        ])

        # --- 3. Pivot to combine SYMBOL1 and SYMBOL2 ---
        symbol1_df = (
            df.filter(pl.col("symbol") == SYMBOL1)
            .select(pl.exclude("symbol"))
            .rename({
                "openprice": f"openprice_{SYMBOL1}",
                "normalized_24h_openprice": f"normalized_24h_openprice_{SYMBOL1}",
                "normalized_1h_openprice": f"normalized_1h_openprice_{SYMBOL1}",
            })
        )

        symbol2_df = (
            df.filter(pl.col("symbol") == SYMBOL2)
            .select(pl.exclude("symbol"))
            .rename({
                "openprice": f"openprice_{SYMBOL2}",
                "normalized_24h_openprice": f"normalized_24h_openprice_{SYMBOL2}",
                "normalized_1h_openprice": f"normalized_1h_openprice_{SYMBOL2}",
            })
        )

        agg_df = (
            symbol1_df.join(symbol2_df, on="opentime", how="left")
            .sort("opentime")
            .with_columns([
                (pl.col(f"normalized_24h_openprice_{SYMBOL1}") - pl.col(f"normalized_24h_openprice_{SYMBOL2}")).alias("normalized_spread_24h"),
                (pl.col(f"normalized_1h_openprice_{SYMBOL1}") - pl.col(f"normalized_1h_openprice_{SYMBOL2}")).alias("normalized_spread_1h"),
                abs(pl.col(f"normalized_24h_openprice_{SYMBOL1}") - pl.col(f"normalized_24h_openprice_{SYMBOL2}")).alias("abs_normalized_spread_24h"),
                abs(pl.col(f"normalized_1h_openprice_{SYMBOL1}") - pl.col(f"normalized_1h_openprice_{SYMBOL2}")).alias("abs_normalized_spread_1h"),
            ])
            .filter(pl.col("opentime") == pl.col("opentime").max())
        )

        if agg_df.is_empty():
            logger.warning("No aggregated rows produced.")
            return

        # push_to_db here
        await push_to_db(agg_klines_db_pool, agg_df, symbols)
        await asyncio.sleep(0.1)
        
    except Exception as e :
        logger.error(f'error when process_klines : {e}')

async def produce_raw_klines_from_db(agg_klines_queue, raw_klines_db_pool, minutes=1450):
    # basically fetching the required data for the calculations for every start of a minute
    minutes = 1450  # 1440 minutes or 24 hours + 10 more minutes just in case
    """Fetching klines every minute from db"""
    try:
        while True:
            timestamp = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
            logger.info(f"timestamp: {timestamp - (timestamp % 60)}")

            time_threshold = int(
                time.mktime(
                    (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=minutes)).timetuple()
                )
            )

            while True:
                async with raw_klines_db_pool.execute("SELECT MAX(opentime) FROM bybit_klines") as cursor:
                    row = await cursor.fetchone()
                    max_time = int(row[0] / 1000) if row and row[0] else 0

                target_time = timestamp - (timestamp % 60)
                if max_time >= target_time:
                    break

                logger.info("Waiting for fresh data ...")
                await asyncio.sleep(1)

            query = """
                    SELECT symbol, opentime, openprice
                    FROM bybit_klines
                    WHERE symbol IN ('BTCUSDT', 'SUIUSDT')
                    AND timestamp >= ?
                    ORDER BY opentime ASC
                    """

            async with raw_klines_db_pool.execute(query, (time_threshold,)) as cursor:
                rows = await cursor.fetchall()

            if not rows:
                logger.warning("No rows fetched from DB.")
            elif len(rows) / 2 >= minutes:
                await agg_klines_queue.put(np.array(rows))
                logger.info(f"Pushed {len(rows)} rows to queue. Sleeping until next minute.")
            else:
                logger.info("Not enough data yet; waiting for next cycle.")

            # Sleep until the next minute boundary
            now = datetime.datetime.now(datetime.timezone.utc).timestamp()
            next_minute = ((int(now) - (int(now) % 60)) + 60)
            await asyncio.sleep(max(0, next_minute - now))

    except Exception as e:
        logger.error(f"Error in produce_raw_klines_from_db: {e}", exc_info=True)


async def aggregate_klines(queue, agg_klines_db_pool, symbols):
    """
    Continuously consumes klines from queue and processes them.
    """
    try:
        while True:
            klines = await queue.get()
            await process_klines(klines, symbols, agg_klines_db_pool)
            queue.task_done()

    except Exception as e:
        logger.error(f"Error in aggregate_klines: {e}", exc_info=True)

