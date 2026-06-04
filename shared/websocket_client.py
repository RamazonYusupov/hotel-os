import asyncio
import json
import logging
import websockets
from typing import Callable, Dict, List, Any, Set

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("WSClient")

class HotelOSWSClient:
    def __init__(self, service_name: str, broker_url: str = "ws://localhost:8000/ws"):
        self.service_name = service_name
        self.broker_url = broker_url
        self.websocket = None
        self.subscriptions: Set[str] = set()
        self.callbacks: Dict[str, List[Callable[[Any], Any]]] = {}
        self.running = False
        self.send_queue = asyncio.Queue()
        self.connected_event = asyncio.Event()

    def subscribe(self, topic: str, callback: Callable[[Any], Any]):
        self.subscriptions.add(topic)
        if topic not in self.callbacks:
            self.callbacks[topic] = []
        self.callbacks[topic].append(callback)
        logger.info(f"{self.service_name} registered callback for topic: {topic}")

    async def publish(self, topic: str, payload: dict):
        logger.info(f"{self.service_name} queueing publish to topic '{topic}': {payload}")
        await self.send_queue.put({"type": "publish", "topic": topic, "payload": payload})

    async def start(self):
        self.running = True
        self.task = asyncio.create_task(self._loop())

    async def stop(self):
        self.running = False
        if self.websocket:
            try:
                await self.websocket.close()
            except Exception:
                pass
        if hasattr(self, 'task'):
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass

    async def _loop(self):
        backoff = 1
        while self.running:
            try:
                logger.info(f"{self.service_name} connecting to broker at {self.broker_url}...")
                async with websockets.connect(self.broker_url) as ws:
                    self.websocket = ws
                    self.connected_event.set()
                    backoff = 1
                    logger.info(f"{self.service_name} connected to broker.")
                    
                    # Re-subscribe to all active subscriptions
                    for topic in self.subscriptions:
                        await ws.send(json.dumps({"type": "subscribe", "topic": topic}))
                    
                    listener_task = asyncio.create_task(self._listen(ws))
                    sender_task = asyncio.create_task(self._send(ws))
                    
                    done, pending = await asyncio.wait(
                        [listener_task, sender_task],
                        return_when=asyncio.FIRST_COMPLETED
                    )
                    
                    for task in pending:
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
            except (websockets.exceptions.ConnectionClosed, OSError) as e:
                logger.warning(f"{self.service_name} WS disconnected: {e}. Reconnecting in {backoff}s...")
                self.websocket = None
                self.connected_event.clear()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
            except Exception as e:
                logger.error(f"{self.service_name} WS loop error: {e}. Reconnecting in {backoff}s...", exc_info=True)
                self.websocket = None
                self.connected_event.clear()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def _listen(self, ws):
        async for message in ws:
            try:
                data = json.loads(message)
                topic = data.get("topic")
                payload = data.get("payload")
                
                # Check for callbacks matching the topic, supporting wildcards
                matched_callbacks = []
                for sub_topic, cbs in self.callbacks.items():
                    if sub_topic == "*" or sub_topic == topic:
                        matched_callbacks.extend(cbs)
                    elif "*" in sub_topic:
                        prefix = sub_topic.split("*")[0]
                        if topic.startswith(prefix):
                            matched_callbacks.extend(cbs)
                            
                for cb in matched_callbacks:
                    if asyncio.iscoroutinefunction(cb):
                        asyncio.create_task(cb(payload))
                    else:
                        cb(payload)
            except Exception as e:
                logger.error(f"Error handling message in {self.service_name}: {e}", exc_info=True)

    async def _send(self, ws):
        while True:
            msg = await self.send_queue.get()
            try:
                await ws.send(json.dumps(msg))
            except Exception as e:
                logger.error(f"Error sending message from {self.service_name}: {e}")
                # Put back in queue to retry
                await self.send_queue.put(msg)
                raise e
            finally:
                self.send_queue.task_done()
