import logging
import uuid
from typing import Dict, List
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from shared.models import Order, OrderStatus, RoomServiceItem
from shared.websocket_client import HotelOSWSClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("RoomService")

# In-memory orders database
orders_db: Dict[str, Order] = {}

ws_client = HotelOSWSClient(service_name="RoomService", broker_url="ws://localhost:8000/ws")

@asynccontextmanager
async def lifespan(app: FastAPI):
    await ws_client.start()
    yield
    await ws_client.stop()

app = FastAPI(title="HotelOS Room Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/orders")
def get_all_orders():
    return list(orders_db.values())

@app.get("/orders/room/{room_number}")
def get_room_orders(room_number: int):
    return [order for order in orders_db.values() if order.room_number == room_number]

@app.post("/orders")
async def place_order(room_number: int, items: List[RoomServiceItem]):
    if not items:
        raise HTTPException(status_code=400, detail="Order must contain at least one item.")
    
    total_price = sum(item.price * item.quantity for item in items)
    order_id = str(uuid.uuid4())
    
    new_order = Order(
        order_id=order_id,
        room_number=room_number,
        items=items,
        total_price=total_price,
        status=OrderStatus.RECEIVED
    )
    
    orders_db[order_id] = new_order
    logger.info(f"Order {order_id} placed for room {room_number} totaling ${total_price:.2f}.")

    # Publish events
    await ws_client.publish("room_service_order_placed", {
        "order_id": order_id,
        "room_number": room_number,
        "items": [item.model_dump() for item in items],
        "total_price": total_price,
        "status": new_order.status.value
    })
    
    return new_order

@app.post("/orders/{order_id}/status")
async def update_order_status(order_id: str, status: OrderStatus):
    if order_id not in orders_db:
        raise HTTPException(status_code=404, detail="Order not found.")
        
    order = orders_db[order_id]
    order.status = status
    logger.info(f"Order {order_id} status updated to {status.value}.")

    # Publish event
    await ws_client.publish("room_service_status_changed", {
        "order_id": order_id,
        "status": status.value
    })
    
    return order
