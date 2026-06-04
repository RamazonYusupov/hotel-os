import logging
import asyncio
from typing import Dict, Optional, List
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
import httpx

from shared.models import Room, RoomType, RoomStatus
from shared.websocket_client import HotelOSWSClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ReceptionService")

# In-memory rooms database
rooms_db: Dict[int, Room] = {}

# Initialize rooms: 24 rooms, 3 floors, 8 rooms per floor
# Floors 1 (101-108), 2 (201-208), 3 (301-308)
ROOM_TYPES_PATTERN = [
    RoomType.SINGLE, RoomType.SINGLE,
    RoomType.DOUBLE, RoomType.DOUBLE,
    RoomType.SUITE, RoomType.SUITE,
    RoomType.ACCESSIBLE, RoomType.ACCESSIBLE
]

ROOM_PRICES = {
    RoomType.SINGLE: 100.0,
    RoomType.DOUBLE: 150.0,
    RoomType.SUITE: 300.0,
    RoomType.ACCESSIBLE: 120.0
}

def init_db():
    for floor in [1, 2, 3]:
        for room_index in range(1, 9):
            room_number = floor * 100 + room_index
            room_type = ROOM_TYPES_PATTERN[room_index - 1]
            price = ROOM_PRICES[room_type]
            rooms_db[room_number] = Room(
                room_number=room_number,
                floor=floor,
                room_type=room_type,
                status=RoomStatus.CLEAN,
                price=price
            )
    logger.info("Room database pre-seeded successfully.")

init_db()

# WS Client configuration
ws_client = HotelOSWSClient(service_name="ReceptionService", broker_url="ws://localhost:8000/ws")

async def on_room_status_changed_event(payload: dict):
    room_number = payload.get("room_number")
    new_status = payload.get("status")
    if room_number in rooms_db:
        logger.info(f"Syncing room {room_number} status to {new_status} in local Reception state.")
        rooms_db[room_number].status = RoomStatus(new_status)
        if new_status == RoomStatus.CLEAN:
            # If a room becomes clean (e.g. housekeeping finished or maintenance resolved),
            # verify if it should clear guest data
            if rooms_db[room_number].guest_name is not None:
                rooms_db[room_number].guest_name = None
                rooms_db[room_number].nights = None

ws_client.subscribe("room_status_changed", on_room_status_changed_event)

async def on_maintenance_status_changed_event(payload: dict):
    status = payload.get("status")
    room_number = payload.get("room_number")
    if status == "Resolved" and room_number in rooms_db:
        room = rooms_db[room_number]
        # Restore status to Occupied if guest details are present, otherwise Clean
        next_status = RoomStatus.OCCUPIED if room.guest_name is not None else RoomStatus.CLEAN
        logger.info(f"Maintenance resolved for room {room_number}. Syncing status to {next_status.value} (has guest: {room.guest_name is not None})")
        room.status = next_status
        
        # Publish status update
        await ws_client.publish("room_status_changed", {
            "room_number": room_number,
            "status": next_status.value
        })

ws_client.subscribe("maintenance_status_changed", on_maintenance_status_changed_event)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start WS Client background task
    await ws_client.start()
    yield
    # Stop WS Client
    await ws_client.stop()

app = FastAPI(title="HotelOS Reception Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/rooms")
def get_rooms():
    return list(rooms_db.values())

@app.post("/check-in")
async def check_in(guest_name: str, room_type: RoomType, nights: int, floor_preference: Optional[int] = None, room_number: Optional[int] = None):
    if room_number is not None:
        if room_number not in rooms_db:
            raise HTTPException(status_code=404, detail="Room not found.")
        selected_room = rooms_db[room_number]
        if selected_room.status != RoomStatus.CLEAN:
            raise HTTPException(status_code=400, detail=f"Room {room_number} is not clean/vacant (current status: {selected_room.status.value}).")
        if selected_room.room_type != room_type:
            raise HTTPException(status_code=400, detail=f"Room {room_number} is of type {selected_room.room_type.value}, not {room_type.value}.")
    else:
        # Find matching rooms
        available_rooms = [
            r for r in rooms_db.values()
            if r.status == RoomStatus.CLEAN and r.room_type == room_type
        ]

        if not available_rooms:
            raise HTTPException(status_code=400, detail=f"No vacant Clean {room_type.value} rooms available.")

        # Match floor preference if possible
        selected_room = None
        if floor_preference is not None:
            floor_rooms = [r for r in available_rooms if r.floor == floor_preference]
            if floor_rooms:
                selected_room = floor_rooms[0]
                logger.info(f"Matched floor preference {floor_preference} for guest {guest_name}.")
        
        # Fallback to any floor
        if not selected_room:
            selected_room = available_rooms[0]
            if floor_preference is not None:
                logger.info(f"Could not match floor preference {floor_preference}; fell back to room {selected_room.room_number}.")

    # Set status to Occupied
    selected_room.status = RoomStatus.OCCUPIED
    selected_room.guest_name = guest_name
    selected_room.nights = nights

    # Publish events
    await ws_client.publish("guest_checked_in", {
        "room_number": selected_room.room_number,
        "guest_name": guest_name,
        "nights": nights
    })
    await ws_client.publish("room_status_changed", {
        "room_number": selected_room.room_number,
        "status": selected_room.status.value
    })

    return selected_room

@app.post("/check-out")
async def check_out(room_number: int, discount_code: Optional[str] = None, late_checkout: bool = False):
    if room_number not in rooms_db:
        raise HTTPException(status_code=404, detail="Room not found.")

    room = rooms_db[room_number]
    if room.status != RoomStatus.OCCUPIED:
        raise HTTPException(status_code=400, detail="Room is not occupied.")

    # 1. Base rate
    base_charge = room.nights * room.price

    # 2. Get room service bill
    food_charge = 0.0
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.get(f"http://localhost:8002/orders/room/{room_number}")
            if response.status_code == 200:
                orders = response.json()
                # Sum the price of delivered orders
                for order in orders:
                    if order.get("status") == "Delivered":
                        food_charge += order.get("total_price", 0.0)
            else:
                logger.warning(f"Failed to fetch food orders for room {room_number}: HTTP {response.status_code}")
    except Exception as e:
        logger.error(f"Error querying Room Service for room {room_number}: {e}")

    # 3. Late checkout fee
    late_checkout_fee = 50.0 if late_checkout else 0.0

    # 4. Discount code calculation
    discount = 0.0
    if discount_code:
        code = discount_code.strip().upper()
        if code == "SAVE10":
            discount = base_charge * 0.10  # 10% off room base charge
        elif code == "WELCOME20":
            discount = 20.0  # Flat $20 discount
        else:
            logger.info(f"Invalid discount code applied: {discount_code}")

    # Calculate final bill
    total_bill = max(base_charge + food_charge + late_checkout_fee - discount, 0.0)

    guest_name = room.guest_name

    # Reset room status to Dirty
    room.status = RoomStatus.DIRTY
    room.guest_name = None
    room.nights = None

    # Publish events
    await ws_client.publish("room_vacated", {
        "room_number": room.room_number,
        "total_bill": total_bill
    })
    await ws_client.publish("room_status_changed", {
        "room_number": room.room_number,
        "status": room.status.value
    })

    return {
        "room_number": room_number,
        "guest_name": guest_name,
        "base_charge": base_charge,
        "room_service_charge": food_charge,
        "late_checkout_fee": late_checkout_fee,
        "discount_applied": discount,
        "total_bill": total_bill
    }

@app.post("/rooms/{room_number}/status")
async def update_room_status(room_number: int, status: RoomStatus):
    if room_number not in rooms_db:
        raise HTTPException(status_code=404, detail="Room not found.")
    
    room = rooms_db[room_number]
    room.status = status
    if status == RoomStatus.CLEAN:
        room.guest_name = None
        room.nights = None

    await ws_client.publish("room_status_changed", {
        "room_number": room_number,
        "status": status.value
    })

    return room
