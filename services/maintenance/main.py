import logging
import uuid
from typing import Dict, List, Optional
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from shared.models import MaintenanceIssue, MaintenanceStatus, UrgencyLevel
from shared.websocket_client import HotelOSWSClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("MaintenanceService")

# In-memory issues database
issues_db: Dict[str, MaintenanceIssue] = {}

ws_client = HotelOSWSClient(service_name="MaintenanceService", broker_url="ws://localhost:8000/ws")

@asynccontextmanager
async def lifespan(app: FastAPI):
    await ws_client.start()
    yield
    await ws_client.stop()

app = FastAPI(title="HotelOS Maintenance Service", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/issues")
def get_all_issues():
    return list(issues_db.values())

@app.post("/issues")
async def report_issue(room_number: int, description: str, urgency: UrgencyLevel):
    issue_id = str(uuid.uuid4())
    
    new_issue = MaintenanceIssue(
        issue_id=issue_id,
        room_number=room_number,
        description=description,
        urgency=urgency,
        status=MaintenanceStatus.PENDING
    )
    
    issues_db[issue_id] = new_issue
    logger.info(f"Maintenance reported for room {room_number} (ID: {issue_id}): {description} [{urgency.value}]")

    # Publish maintenance reported event
    await ws_client.publish("maintenance_reported", {
        "issue_id": issue_id,
        "room_number": room_number,
        "description": description,
        "urgency": urgency.value,
        "status": new_issue.status.value
    })
    
    # Put the room into "Maintenance" status at reception
    await ws_client.publish("room_status_changed", {
        "room_number": room_number,
        "status": "Maintenance"
    })
    
    return new_issue

@app.post("/issues/{issue_id}/assign")
async def assign_technician(issue_id: str, assigned_technician: str):
    if issue_id not in issues_db:
        raise HTTPException(status_code=404, detail="Maintenance issue not found.")
        
    issue = issues_db[issue_id]
    if issue.status == MaintenanceStatus.RESOLVED:
        raise HTTPException(status_code=400, detail="Cannot assign technician to a resolved issue.")
        
    issue.status = MaintenanceStatus.ASSIGNED
    issue.assigned_technician = assigned_technician
    logger.info(f"Issue {issue_id} assigned to technician {assigned_technician}.")

    # Publish event
    await ws_client.publish("maintenance_status_changed", {
        "issue_id": issue_id,
        "status": issue.status.value,
        "assigned_technician": assigned_technician
    })
    
    return issue

@app.post("/issues/{issue_id}/resolve")
async def resolve_issue(issue_id: str):
    if issue_id not in issues_db:
        raise HTTPException(status_code=404, detail="Maintenance issue not found.")
        
    issue = issues_db[issue_id]
    issue.status = MaintenanceStatus.RESOLVED
    logger.info(f"Issue {issue_id} resolved for room {issue.room_number}.")

    # Publish status changed event
    await ws_client.publish("maintenance_status_changed", {
        "issue_id": issue_id,
        "room_number": issue.room_number,
        "status": issue.status.value,
        "assigned_technician": issue.assigned_technician
    })
    
    return issue
