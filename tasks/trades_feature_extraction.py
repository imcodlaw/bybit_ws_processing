"""
Features extraction
"""

from logging_config import logger
import polars as pl
import numpy as np
import datetime
import asyncio
import time
from db.connection import push_to_db

# async def push_to_db(db_pool, data) :
#     query = """ 
#             INSERT INTO bybit_minutely_features (
#             current_timestamp, 
#             timestamp, 
#             symbol,
#             normalized_24h_quotevolume, 
#             normalized_1h_quotevolume, 
#             normalized_24h_buyer_maker_quotevolume, 
#             normalized_1h_buyer_maker_quotevolume, 
#             normalized_24h_buyer_taker_quotevolume, 
#             normalized_1h_buyer_taker_quotevolume, 
#             normalized_spread_24h_maker_taker, 
#             normalized_spread_1h_maker_taker, 
#             abs_normalized_spread_24h_maker_taker,
#             abs_normalized_spread_1h_maker_taker)
#             VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
#             """
#     try :
#         await db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(agg) for agg in data.to_numpy()])
#         await db_pool.commit()

#         async with db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(row) for row in data.to_numpy()]):
#             await db_pool.commit()
#         logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db for coins : {sorted(data['symbol'].unique())}")

#     except Exception as e :
#         logger.error(f'Error when push_to_db : {e}')

async def process_trades(trades, agg_trades_db_pool):
    """Process trades and aggregate them by 1-minute intervals."""
    try :
        trades_df = pl.DataFrame(np.array(trades), 
                                 schema=['timestamp',
                                         'symbol',
                                         'quotevolume',
                                         'buyer_maker_quotevolume',
                                         'buyer_taker_quotevolume']).with_columns(
                                             pl.col('timestamp').cast(pl.Int64), 
                                             pl.col('quotevolume', 
                                                    'buyer_maker_quotevolume', 
                                                    'buyer_taker_quotevolume').cast(pl.Float64))
        
        trades_df = trades_df.lazy().with_columns(
            (pl.col('quotevolume').rolling_mean(1440).over('symbol')).alias('rm_1440_quotevolume'),
            (pl.col('quotevolume').rolling_std(1440).over('symbol')).alias('rs_1440_quotevolume'),
            (pl.col('quotevolume').rolling_mean(60).over('symbol')).alias('rm_60_quotevolume'),
            (pl.col('quotevolume').rolling_std(60).over('symbol')).alias('rs_60_quotevolume'),

            (pl.col('buyer_maker_quotevolume').rolling_mean(1440).over('symbol')).alias('rm_1440_bm_quotevolume'),
            (pl.col('buyer_maker_quotevolume').rolling_std(1440).over('symbol')).alias('rs_1440_bm_quotevolume'),
            (pl.col('buyer_maker_quotevolume').rolling_mean(60).over('symbol')).alias('rm_60_bm_quotevolume'),
            (pl.col('buyer_maker_quotevolume').rolling_std(60).over('symbol')).alias('rs_60_bm_quotevolume'),

            (pl.col('buyer_taker_quotevolume').rolling_mean(1440).over('symbol')).alias('rm_1440_bt_quotevolume'),
            (pl.col('buyer_taker_quotevolume').rolling_std(1440).over('symbol')).alias('rs_1440_bt_quotevolume'),
            (pl.col('buyer_taker_quotevolume').rolling_mean(60).over('symbol')).alias('rm_60_bt_quotevolume'),
            (pl.col('buyer_taker_quotevolume').rolling_std(60).over('symbol')).alias('rs_60_bt_quotevolume'),
            ).with_columns(
                ((pl.col('quotevolume') - pl.col('rm_1440_quotevolume').shift(1))/pl.col('rs_1440_quotevolume').shift(1)).alias('normalized_24h_quotevolume'),
                ((pl.col('quotevolume') - pl.col('rm_60_quotevolume').shift(1))/pl.col('rs_60_quotevolume').shift(1)).alias('normalized_1h_quotevolume'),

                ((pl.col('buyer_maker_quotevolume') - pl.col('rm_1440_bm_quotevolume').shift(1))/pl.col('rs_1440_bm_quotevolume').shift(1)).alias('normalized_24h_buyer_maker_quotevolume'),
                ((pl.col('buyer_maker_quotevolume') - pl.col('rm_60_bm_quotevolume').shift(1))/pl.col('rs_60_bm_quotevolume').shift(1)).alias('normalized_1h_buyer_maker_quotevolume'),

                ((pl.col('buyer_taker_quotevolume') - pl.col('rm_1440_bt_quotevolume').shift(1))/pl.col('rs_1440_bt_quotevolume').shift(1)).alias('normalized_24h_buyer_taker_quotevolume'),
                ((pl.col('buyer_taker_quotevolume') - pl.col('rm_60_bt_quotevolume').shift(1))/pl.col('rs_60_bt_quotevolume').shift(1)).alias('normalized_1h_buyer_taker_quotevolume')
                ).with_columns(
                    (pl.col('normalized_24h_buyer_maker_quotevolume') - pl.col('normalized_24h_buyer_taker_quotevolume')).alias('normalized_spread_24h_maker_taker'),
                    (pl.col('normalized_1h_buyer_maker_quotevolume') - pl.col('normalized_1h_buyer_taker_quotevolume')).alias('normalized_spread_1h_maker_taker'),
                    (abs(pl.col('normalized_24h_buyer_maker_quotevolume') - pl.col('normalized_24h_buyer_taker_quotevolume'))).alias('abs_normalized_spread_24h_maker_taker'),
                    (abs(pl.col('normalized_1h_buyer_maker_quotevolume') - pl.col('normalized_1h_buyer_taker_quotevolume'))).alias('abs_normalized_spread_1h_maker_taker')
                    ).top_k(1, by = 'timestamp').select(pl.col('timestamp',
                                                                'symbol',
                                                                'normalized_24h_quotevolume',
                                                                'normalized_1h_quotevolume',
                                                                'normalized_24h_buyer_maker_quotevolume',
                                                                'normalized_1h_buyer_maker_quotevolume',
                                                                'normalized_24h_buyer_taker_quotevolume',
                                                                'normalized_1h_buyer_taker_quotevolume',
                                                                'normalized_spread_24h_maker_taker',
                                                                'normalized_spread_1h_maker_taker',
                                                                'abs_normalized_spread_24h_maker_taker',
                                                                'abs_normalized_spread_1h_maker_taker'
                                                                )).collect()
        query = """ 
            INSERT INTO bybit_minutely_features (
            current_timestamp, 
            timestamp, 
            symbol,
            normalized_24h_quotevolume, 
            normalized_1h_quotevolume, 
            normalized_24h_buyer_maker_quotevolume, 
            normalized_1h_buyer_maker_quotevolume, 
            normalized_24h_buyer_taker_quotevolume, 
            normalized_1h_buyer_taker_quotevolume, 
            normalized_spread_24h_maker_taker, 
            normalized_spread_1h_maker_taker, 
            abs_normalized_spread_24h_maker_taker,
            abs_normalized_spread_1h_maker_taker)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            """
        
        await push_to_db(agg_trades_db_pool, trades_df, query)

    except Exception as e :
        logger.error(f'Error when running process_trades : {e}')

async def produce_from_agg_trades_db(queue, db_pool):
    try :
        while True:
            now = datetime.datetime.now(datetime.timezone.utc).timestamp()
            standardized_now = int(now - (now%60))

            no_data = True
            while no_data :
                query_time = """
                SELECT max(timestamp)
                FROM
                `bybit_minutely_agg_trades`
                """

                async with db_pool.execute(query_time) as cursor1 :
                    max_time = await cursor1.fetchone()
                    max_time = int(max_time[0])
                    logger.info(f"max_time : {max_time} : timestamp : {(int(datetime.datetime.now(datetime.timezone.utc).timestamp()) - (int(datetime.datetime.now(datetime.timezone.utc).timestamp()) % 60))}")
                
                if (standardized_now - max_time) <= 60 :
                    query = """
                        SELECT 
                        timestamp, symbol, quotevolume, buyer_maker_quotevolume, buyer_taker_quotevolume
                        FROM bybit_minutely_agg_trades
                        WHERE timestamp >= ? AND timestamp < ?
                    """
                    start_time = standardized_now - (60 * 60 * 24) - 60
                    end_time = standardized_now
                    async with db_pool.execute(query, (start_time, end_time,)) as cursor2:
                        logger.info(f'fetching data from {start_time} to {end_time}')
                        rows = await cursor2.fetchall()
                        if rows :
                            no_data = False
                            if (len(rows)/4) >= 1440 :
                                await queue.put(np.array(rows))
                                logger.info(f"Starting process at {now} and sleeping for {((int(now) - (int(now)%60)) + 60) - now} sec; len data per symbol : {len(rows)/4}")
                            else :
                                logger.info(f'current rows of data per symbol {len(rows)/4}')
                                logger.info(f"Still not enough data, sleep for {((int(now) - (int(now)%60)) + 60) - now} sec")

                else : 
                    no_data = True
                    logger.info('current minute data still not available, waiting...')
                    await asyncio.sleep(1)

            sleep_duration = 60 - (time.time() % 60)
            logger.info(f"Fetching data from db at {datetime.datetime.now(datetime.timezone.utc).timestamp()} and sleeping for {sleep_duration} sec")
            await asyncio.sleep(sleep_duration)

    except Exception as e:
        logger.error(f"Error in produce_from_db: {e}")


async def extract_trades_features(queue, agg_trades_db_pool):
    """
    Continuously consumes trades from queue and processes them.
    """
    try:
        while True:
            trades = await queue.get()
            await process_trades(trades, agg_trades_db_pool)
            queue.task_done()
            await asyncio.sleep(0.01)

    except Exception as e:
        logger.error(f"Error in aggregate_trades: {e}", exc_info=True)