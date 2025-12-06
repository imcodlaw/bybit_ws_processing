import aiosqlite
from logging_config import logger
import datetime
# from bybit_ws.config import TRADE_DB_FILE

async def create_db_pool(DB_PATH):
    conn = await aiosqlite.connect(DB_PATH)
    await conn.execute("PRAGMA journal_mode=WAL;")
    await conn.execute("PRAGMA synchronous=NORMAL;")
    return conn

async def push_to_db(db_pool, data, query) :
    # query = """ 
    #         INSERT INTO bybit_minutely_features (
    #         current_timestamp, 
    #         timestamp, 
    #         symbol,
    #         normalized_24h_quotevolume, 
    #         normalized_1h_quotevolume, 
    #         normalized_24h_buyer_maker_quotevolume, 
    #         normalized_1h_buyer_maker_quotevolume, 
    #         normalized_24h_buyer_taker_quotevolume, 
    #         normalized_1h_buyer_taker_quotevolume, 
    #         normalized_spread_24h_maker_taker, 
    #         normalized_spread_1h_maker_taker, 
    #         abs_normalized_spread_24h_maker_taker,
    #         abs_normalized_spread_1h_maker_taker)
    #         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
    #         """
    try :

        async with db_pool.executemany(query, [(int(datetime.datetime.now(datetime.timezone.utc).timestamp()),) + tuple(row) for row in data.to_numpy()]):
            await db_pool.commit()
        logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db")
    
    except Exception as e :
        logger.error(f'Error when push_to_db : {e}')
