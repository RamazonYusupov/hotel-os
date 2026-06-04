import json
import logging
from typing import Dict, Set, List
from datetime import datetime
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Broker")

app = FastAPI(title="HotelOS Message Broker")

# Allow CORS for ease of development and testing across ports
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Active WebSocket connections and their subscriptions
# maps websocket -> set of subscribed topics
active_connections: Dict[WebSocket, Set[str]] = {}

# Event history ring buffer (last 100 events)
event_history: List[dict] = []
MAX_EVENT_HISTORY = 100

def matches_topic(sub_pattern: str, topic: str) -> bool:
    if sub_pattern == "*":
        return True
    if "*" in sub_pattern:
        prefix = sub_pattern.split("*")[0]
        return topic.startswith(prefix)
    return sub_pattern == topic

async def broadcast_event(topic: str, payload: dict):
    # Log the event in broker memory
    event_entry = {
        "timestamp": datetime.now().isoformat(),
        "topic": topic,
        "payload": payload
    }
    event_history.append(event_entry)
    if len(event_history) > MAX_EVENT_HISTORY:
        event_history.pop(0)

    # Prepare message
    message = json.dumps({
        "topic": topic,
        "payload": payload,
        "timestamp": event_entry["timestamp"]
    })

    # Broadcast to matching clients
    disconnected = []
    for client, subs in active_connections.items():
        try:
            # Check if client has a matching subscription
            matched = any(matches_topic(sub, topic) for sub in subs)
            if matched:
                await client.send_text(message)
        except Exception as e:
            logger.error(f"Error broadcasting to client: {e}")
            disconnected.append(client)

    # Clean up any failed connections
    for client in disconnected:
        if client in active_connections:
            active_connections.pop(client)

@app.get("/api/status")
def get_status():
    return {
        "status": "online",
        "connections_count": len(active_connections),
        "history_count": len(event_history)
    }

@app.get("/api/events")
def get_event_history():
    return event_history

@app.post("/api/publish")
async def publish_event_http(topic: str, payload: dict):
    """Allow publishing events via simple HTTP POST."""
    await broadcast_event(topic, payload)
    return {"status": "published"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections[websocket] = set()
    logger.info("New client connected to Broker.")
    try:
        while True:
            # Receive text or JSON message
            data_text = await websocket.receive_text()
            try:
                data = json.loads(data_text)
            except json.JSONDecodeError:
                logger.warning(f"Malformed JSON received: {data_text}")
                continue

            msg_type = data.get("type")
            topic = data.get("topic")

            if msg_type == "subscribe" and topic:
                active_connections[websocket].add(topic)
                logger.info(f"Client subscribed to topic: {topic}")
            
            elif msg_type == "unsubscribe" and topic:
                if topic in active_connections[websocket]:
                    active_connections[websocket].remove(topic)
                logger.info(f"Client unsubscribed from topic: {topic}")

            elif msg_type == "publish" and topic:
                payload = data.get("payload", {})
                logger.info(f"Publish request received for topic '{topic}': {payload}")
                await broadcast_event(topic, payload)

    except WebSocketDisconnect:
        logger.info("Client disconnected from Broker.")
    except Exception as e:
        logger.error(f"Error in websocket loop: {e}", exc_info=True)
    finally:
        if websocket in active_connections:
            active_connections.pop(websocket)

# Mount frontend files (must be at the end, after other routes)
app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
