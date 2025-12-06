"""

Klines data from bybit do not contain volume and quotevolume data. The only way to obtain volume and quotevolume data from bybit
is by fetching trades data and aggregate them based on arbitrary timeframes.

The goal is to obtain 1 minute volume and quotevolume data. To reach that goal, this script fetches the previous 1 minute of trades data, summing the volume
and quotevolume data, for every start of a minute. Then the aggregated features are pushed to db to be combined later with klines data if necessary.

"""

from logging_config import logger
import polars as pl
import numpy as np
import datetime
import asyncio
from db.connection import push_to_db

# async def push_to_db(db_pool, data) :
#     query = """ 
#             INSERT INTO bybit_minutely_agg_trades (current_timestamp, timestamp, symbol, openprice, highprice, lowprice, closeprice, quotevolume, buyer_maker_quotevolume, buyer_taker_quotevolume, trades)
#             VALUES(?,?,?,?,?,?,?,?,?,?,?)
#             """
#     try :
#         # await db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(agg) for agg in data.to_numpy()])
#         # await db_pool.commit()

#         async with db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(row) for row in data.to_numpy()]):
#             await db_pool.commit()

#         logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db for coins : {sorted(data['symbol'].unique())}")


#     except Exception as e :
#         logger.error(f'Error when push_to_db : {e}')

async def process_trades(trades, agg_trades_db_pool):
    """Process trades and aggregate them by 1-minute intervals."""
    try :
        trades_df = pl.DataFrame(np.array(trades), schema=['timestamp','symbol','side','volume','price','transaction_id']).with_columns(
            pl.col('timestamp').cast(pl.Int64), 
            pl.col('volume', 'price').cast(pl.Float64),
            (pl.col('volume').cast(pl.Float64) * pl.col('price').cast(pl.Float64)).alias('quotevolume'),
            ((pl.col('timestamp').cast(pl.Int64)/1000).cast(pl.Int64) - 
            ((pl.col('timestamp').cast(pl.Int64)/1000).cast(pl.Int64) % 60)).alias('rounded_timestamp'))
        
        bm_df = trades_df.group_by(['symbol', 'side']).agg(pl.col('quotevolume').sum()).filter(pl.col('side') == 'Sell')
        bt_df = trades_df.group_by(['symbol', 'side']).agg(pl.col('quotevolume').sum()).filter(pl.col('side') == 'Buy')

        agg_df = trades_df.group_by(['symbol']).agg(pl.col('rounded_timestamp').first(),
                                                    pl.col('price').first().alias('openprice'),
                                                    pl.col('price').max().alias('highprice'),
                                                    pl.col('price').min().alias('lowprice'),
                                                    pl.col('price').last().alias('closeprice'),
                                                    pl.col('quotevolume').sum(),
                                                    pl.col('transaction_id').count().alias('trades')
                                                        ).join(bm_df.rename({'quotevolume' : 'buyer_maker_quotevolume'}).select(pl.col('symbol', 'buyer_maker_quotevolume')), 
                                                                on = 'symbol', 
                                                                how = 'left').join(
                                                                    bt_df.rename({'quotevolume' : 'buyer_taker_quotevolume'}).select(pl.col('symbol', 'buyer_taker_quotevolume')), 
                                                                    on = 'symbol', 
                                                                    how = 'left')
        agg_df = agg_df.with_columns((pl.col('buyer_maker_quotevolume', 'buyer_taker_quotevolume').fill_null(0))).select(pl.col(
            'rounded_timestamp',
            'symbol',
            'openprice',
            'highprice',
            'lowprice',
            'closeprice',
            'quotevolume',
            'buyer_maker_quotevolume',
            'buyer_taker_quotevolume',
            'trades'))
        
        query = """ 
        INSERT INTO bybit_minutely_agg_trades (current_timestamp, timestamp, symbol, openprice, highprice, lowprice, closeprice, quotevolume, buyer_maker_quotevolume, buyer_taker_quotevolume, trades)
        VALUES(?,?,?,?,?,?,?,?,?,?,?)
        """

        await push_to_db(agg_trades_db_pool, agg_df, query)

    except Exception as e :
        logger.error(f'Error when running process_trades : {e}')

async def produce_raw_trades_from_db(minutely_trades_queue, raw_trade_db_pool):
    """Fetch trades from the database for the current 1-minute window."""
    try :
        while True:
            now = datetime.datetime.now(datetime.timezone.utc).timestamp()
            standardized_now = ((now * 1000) - (now * 1000)%60000)

            # basically fetching a complete 1 minute data before the current minute
            query = """
                    SELECT timestamp, symbol, side, volume, price, transaction_id
                    FROM bybit_trades
                    WHERE timestamp >= ? AND timestamp < ?
                    """

            async with raw_trade_db_pool.execute(query, ((standardized_now) - 60000, standardized_now)) as cursor:
                rows = await cursor.fetchall()
                if rows :
                    logger.info(f'fetched data {np.array(rows).shape}')
                    await minutely_trades_queue.put(np.array(rows))
                    
                else :
                    await asyncio.sleep(0.5)

            now = datetime.datetime.now(datetime.timezone.utc).timestamp()
            time_sleep = int((now - (now % 60)) + 60) - datetime.datetime.now(datetime.timezone.utc).timestamp()

            if time_sleep > 0:
                logger.info(
                    f"Sleeping {time_sleep:.2f}s until next fetch window "
                    f"({datetime.datetime.now(datetime.timezone.utc)})"
                    )
                await asyncio.sleep(time_sleep)
            else:
                # Time drift safeguard: small delay before retry
                logger.warning(f"Negative or zero sleep detected ({time_sleep:.2f}s) — retrying immediately.")
                await asyncio.sleep(0.5)

    except Exception as e:
        logger.error(f"Error in produce_raw_trades_from_db: {e}")


async def aggregate_trades(queue, agg_trades_db_pool):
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