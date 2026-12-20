import asyncpg
import datetime
import os
from logging_config import logger
from dotenv import load_dotenv
load_dotenv()
# from bybit_ws.config import TRADE_DB_FILE


# async def create_db_pool(DB_PATH):
#     conn = await aiosqlite.connect(DB_PATH)
#     await conn.execute("PRAGMA journal_mode=WAL;")
#     await conn.execute("PRAGMA synchronous=NORMAL;")
#     return conn

async def create_db_pool():
    return await asyncpg.create_pool(
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_NAME"),
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", 5432))
    )
# async def push_to_db(db_pool, query, data) :
#     # query = """ 
#     #         INSERT INTO bybit_minutely_features (
#     #         current_timestamp, 
#     #         timestamp, 
#     #         symbol,
#     #         normalized_24h_quotevolume, 
#     #         normalized_1h_quotevolume, 
#     #         normalized_24h_buyer_maker_quotevolume, 
#     #         normalized_1h_buyer_maker_quotevolume, 
#     #         normalized_24h_buyer_taker_quotevolume, 
#     #         normalized_1h_buyer_taker_quotevolume, 
#     #         normalized_spread_24h_maker_taker, 
#     #         normalized_spread_1h_maker_taker, 
#     #         abs_normalized_spread_24h_maker_taker,
#     #         abs_normalized_spread_1h_maker_taker)
#     #         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
#     #         """
#     try :

#         async with db_pool.executemany(query, data):
#             await db_pool.commit()
#         logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db")
    
#     except Exception as e :
#         logger.error(f'Error when push_to_db : {e}')


# async def push_to_db(db_pool, query, data) :
#     try :
#         async with db_pool.executemany(query, data):
#             await db_pool.commit()
#         logger.info(f"{datetime.datetime.now(datetime.timezone.utc)} Successfully insert into db")
    
#     except Exception as e :
#         logger.error(f'Error when push_to_db : {e}')

async def push_to_db(pool, query, data):
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, data)

        logger.info("Successfully inserted into DB")

    except Exception as e:
        logger.error(f"Error in push_to_db: {e}")