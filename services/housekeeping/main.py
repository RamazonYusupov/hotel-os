import logging
from typing import Dict, List
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from shared.models import HousekeepingTask, HousekeepingStatus
from shared.websocket_client import HotelOSWSClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("HousekeepingService")

# In-memory housekeeping queue
queue_db: Dict[int, HousekeepingTask] = {}

ws_client = HotelOSWSClient(service_name="HousekeepingService", broker_url="ws://localhost:8000/ws")

async def on_room_status_changed(payload: dict):
    room_number = payload.get("room_number")
    new_status = payload.get("status")
    
    # When a room becomes Dirty (e.g. guest checked out), queue it for cleaning
    if new_status == "Dirty":
        if room_number not in queue_db or queue_db[room_number].status == HousekeepingStatus.CLEAN:
            logger.info(f"Room {room_number} is Dirty. Adding to cleaning queue.")
            queue_db[room_number] = HousekeepingTask(
                room_number=room_number,
                status=HousekeepingStatus.DIRTY,
                assigned_housekeeper=None
            )

ws_client.subscribe("room_status_changed", on_room_status_changed)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await ws_client.start()
    yield
    await ws_client.stop()

app = FastAPI(title="HotelOS Housekeeping Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/queue")
def get_cleaning_queue():
    return list(queue_db.values())

@app.post("/queue/{room_number}/assign")
async def assign_housekeeper(room_number: int, housekeeper_name: str):
    # If room is not currently tracked, but is being assigned, let's create a task
    if room_number not in queue_db:
        queue_db[room_number] = HousekeepingTask(
            room_number=room_number,
            status=HousekeepingStatus.DIRTY,
            assigned_housekeeper=None
        )
        
    task = queue_db[room_number]
    if task.status == HousekeepingStatus.CLEAN:
        raise HTTPException(status_code=400, detail="Room is already cleaned.")
        
    task.status = HousekeepingStatus.CLEANING
    task.assigned_housekeeper = housekeeper_name
    logger.info(f"Room {room_number} cleaning assigned to {housekeeper_name}.")

    # Publish room status change (Transitions Dirty -> Cleaning)
    await ws_client.publish("room_status_changed", {
        "room_number": room_number,
        "status": "Cleaning"
    })
    
    return task

@app.post("/queue/{room_number}/complete")
async def complete_cleaning(room_number: int):
    if room_number not in queue_db:
        raise HTTPException(status_code=404, detail="Housekeeping task not found.")
        
    task = queue_db[room_number]
    if task.status != HousekeepingStatus.CLEANING:
        raise HTTPException(status_code=400, detail="Room must be in Cleaning status to complete.")
        
    task.status = HousekeepingStatus.CLEAN
    logger.info(f"Room {room_number} cleaning completed by {task.assigned_housekeeper}.")

    # Publish room status change (Transitions Cleaning -> Clean)
    await ws_client.publish("room_status_changed", {
        "room_number": room_number,
        "status": "Clean"
    })
    
    return task
