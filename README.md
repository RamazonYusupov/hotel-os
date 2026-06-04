# HotelOS

HotelOS is a real-time, event-driven microservices-based CRM and management system for hotels. It is designed to handle guest bookings, room service requests, housekeeping tasks, maintenance issue reporting, and centralized system monitoring.

## Architecture Overview

HotelOS is built using a modern event-driven architecture with **FastAPI**, **WebSockets**, and a centralized message broker.

```mermaid
graph TD
    Broker[Message Broker :8000] <--> |WebSocket Pub/Sub| Reception[Reception Service :8001]
    Broker <--> |WebSocket Pub/Sub| RoomService[Room Service :8002]
    Broker <--> |WebSocket Pub/Sub| Maintenance[Maintenance Service :8003]
    Broker <--> |WebSocket Pub/Sub| Housekeeping[Housekeeping Service :8004]
    
    Frontend[Web Interface] <--> |HTTP & WebSockets| Broker
```

### Components

1. **Message Broker (`services.broker`)**: The central communication hub of the application. It manages all active WebSocket connections, processes pub/sub topic patterns (including wildcard `*` subscriptions), maintains an event history ring-buffer, and exposes REST endpoints.
2. **Reception Service (`services.reception`)**: Manages the room database, guest check-ins/check-outs, and updates room occupancies and status fields.
3. **Room Service (`services.room_service`)**: Handles culinary and amenities ordering, tracking orders from reception through preparation and delivery.
4. **Housekeeping Service (`services.housekeeping`)**: Assigns and monitors cleaning tasks for dirty rooms, notifying the broker when a room is clean and ready.
5. **Maintenance Service (`services.maintenance`)**: Manages and dispatches facilities maintenance, tracking room issues by severity level (Low, Medium, High).
6. **Frontend Web UI (`frontend/`)**: Provides dashboards for Guests, Administrators, Receptionists, Housekeeping, and Maintenance staff.

---

## Installation & Setup

### Prerequisites

- Python 3.10+
- Git

### Installation

1. Clone the repository:
   ```bash
   git clone https://github.com/RamazonYusupov/hotel-os.git
   cd hotel-os
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

---

## Running the Application

To launch all HotelOS microservices in parallel, run the orchestration script:

```bash
python run_dashboard.py
```

This script will start all 5 services concurrently:
* **Broker**: [http://127.0.0.1:8000](http://127.0.0.1:8000) (Also hosts the Web Dashboards)
* **Reception Service**: [http://127.0.0.1:8001](http://127.0.0.1:8001)
* **Room Service**: [http://127.0.0.1:8002](http://127.0.0.1:8002)
* **Maintenance Service**: [http://127.0.0.1:8003](http://127.0.0.1:8003)
* **Housekeeping Service**: [http://127.0.0.1:8004](http://127.0.0.1:8004)

Once running, open [http://127.0.0.1:8000](http://127.0.0.1:8000) in your browser to view the interactive control panel.

---

## Running Tests

An automated test suite is provided to verify all core components and event flows. Run the test runner:

```bash
python test_runner.py
```
