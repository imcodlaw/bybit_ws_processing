from config import BYBIT_REST_URI
import aiohttp

async def fetch_coin_trade(session, category, symbol, limit):
    url = f"{BYBIT_REST_URI}/recent-trade?category={category}&symbol={symbol}&limit={limit}"
    async with session.get(url) as resp:
        resp.raise_for_status()
        return await resp.json()