from pydantic import BaseModel, Field
from typing import List, Optional
from enum import Enum

class RoomType(str, Enum):
    SINGLE = "Single"
    DOUBLE = "Double"
    SUITE = "Suite"
    ACCESSIBLE = "Accessible"

class RoomStatus(str, Enum):
    CLEAN = "Clean"
    DIRTY = "Dirty"
    CLEANING = "Cleaning"
    OCCUPIED = "Occupied"
    MAINTENANCE = "Maintenance"

class Room(BaseModel):
    room_number: int
    floor: int
    room_type: RoomType
    status: RoomStatus
    price: float
    guest_name: Optional[str] = None
    nights: Optional[int] = None

class RoomServiceItem(BaseModel):
    name: str
    price: float
    quantity: int

class OrderStatus(str, Enum):
    RECEIVED = "Received"
    PREPARING = "Preparing"
    DELIVERY = "Out for delivery"
    DELIVERED = "Delivered"

class Order(BaseModel):
    order_id: str
    room_number: int
    items: List[RoomServiceItem]
    total_price: float
    status: OrderStatus

class UrgencyLevel(str, Enum):
    LOW = "Low"
    MEDIUM = "Medium"
    HIGH = "High"

class MaintenanceStatus(str, Enum):
    PENDING = "Pending"
    ASSIGNED = "Assigned"
    RESOLVED = "Resolved"

class MaintenanceIssue(BaseModel):
    issue_id: str
    room_number: int
    description: str
    urgency: UrgencyLevel
    status: MaintenanceStatus
    assigned_technician: Optional[str] = None

class HousekeepingStatus(str, Enum):
    DIRTY = "Dirty"
    CLEANING = "Cleaning"
    CLEAN = "Clean"

class HousekeepingTask(BaseModel):
    room_number: int
    status: HousekeepingStatus
    assigned_housekeeper: Optional[str] = None
