import asyncio
import json
import websockets
from websockets.asyncio.client import connect
from config import BYBIT_WS_URI, PING_INTERVAL, PING_TIMEOUT, TRADES_SYMBOLS, KLINES_SYMBOLS
from logging_config import logger
# from bybit_ws.config import BYBIT_URL, KLINES_SYMBOLS, TRADES_SYMBOLS, PING_INTERVAL, PING_TIMEOUT
# from bybit_ws.ws.heartbeat import heartbeat_logger
# from bybit_ws.ws.consumer import consumer_worker
# from bybit_ws.logging_config import logger


async def websocket_handler(message_queue):
    # asyncio.create_task(consumer_worker(message_queue))

    while True:
        ws = None
        try:
            ws = await connect(
                BYBIT_WS_URI,
                ping_interval=PING_INTERVAL,
                ping_timeout=PING_TIMEOUT,
                max_queue=None,
                close_timeout=5,
            )
            logger.info("Connected to WebSocket.")

            # asyncio.create_task(heartbeat_logger(ws))

            subscribe_payload = {
                "req_id": "ws_bybit_combined",
                "op": "subscribe",
                "args": [f"publicTrade.{s}" for s in TRADES_SYMBOLS] +
                        [f"kline.1.{s}" for s in KLINES_SYMBOLS],
            }
            await ws.send(json.dumps(subscribe_payload))
            logger.info(f"📨 Sent subscription: {subscribe_payload}")

            async for message in ws:
                await message_queue.put(message)

        except asyncio.CancelledError:
            logger.info("websocket_handler cancelled.")
            if ws:
                await ws.close()
            raise

        except (websockets.ConnectionClosed, websockets.WebSocketException) as e:
            logger.error(f"⚠ WebSocket error: {e}. Retrying...")
            await asyncio.sleep(1)

        except Exception as e:
            logger.exception(f"Unexpected error in websocket_handler: {e}")
            await asyncio.sleep(1)

        finally:
            if ws:
                try:
                    await ws.close()
                    logger.info("🔌 WebSocket closed cleanly.")
                except Exception as close_err:
                    logger.warning(f"⚠ Error while closing WebSocket: {close_err}")
