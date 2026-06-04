import asyncio
import json
import httpx
import websockets
import sys

# Ports
BROKER_WS = "ws://127.0.0.1:8000/ws"
RECEPTION_URL = "http://127.0.0.1:8001"
ROOM_SERVICE_URL = "http://127.0.0.1:8002"
MAINTENANCE_URL = "http://127.0.0.1:8003"
HOUSEKEEPING_URL = "http://127.0.0.1:8004"

# Color helpers
GREEN = "\033[92m"
RED = "\033[91m"
BLUE = "\033[94m"
YELLOW = "\033[93m"
RESET = "\033[0m"

def print_step(msg):
    print(f"\n{BLUE}[STEP] {msg}{RESET}")

def print_success(msg):
    print(f"{GREEN}[PASS] {msg}{RESET}")

def print_failure(msg):
    print(f"{RED}[FAIL] {msg}{RESET}")

async def wait_for_event(ws, expected_topic, timeout=5):
    """Wait for a specific WebSocket event within a timeout."""
    start_time = asyncio.get_event_loop().time()
    while asyncio.get_event_loop().time() - start_time < timeout:
        try:
            # Read next message with timeout
            msg = await asyncio.wait_for(ws.recv(), timeout=1.0)
            data = json.loads(msg)
            topic = data.get("topic")
            payload = data.get("payload")
            if topic == expected_topic:
                return payload
        except asyncio.TimeoutError:
            continue
    raise TimeoutError(f"Timed out waiting for event: {expected_topic}")

async def run_tests():
    print_step("Initializing Integration Test Suite...")

    # 0. Check if services are online
    async with httpx.AsyncClient() as client:
        try:
            await client.get(f"{RECEPTION_URL}/rooms")
        except Exception:
            print_failure("Services do not seem to be running. Please start run_dashboard.py first!")
            sys.exit(1)

    # Connect to Broker WebSocket
    print_step("Connecting to Message Broker WebSocket...")
    async with websockets.connect(BROKER_WS) as ws:
        # Subscribe to all events
        await ws.send(json.dumps({"type": "subscribe", "topic": "*"}))
        print_success("Connected and subscribed to wildcard (*)")

        async with httpx.AsyncClient() as client:
            # 1. Test Check-in
            print_step("1. Testing Guest Check-in...")
            # Alice wants a Suite on Floor 3 for 3 nights
            checkin_res = await client.post(
                f"{RECEPTION_URL}/check-in",
                params={
                    "guest_name": "Alice Smith",
                    "room_type": "Suite",
                    "nights": 3,
                    "floor_preference": 3
                }
            )
            assert checkin_res.status_code == 200, "Check-in request failed"
            room_data = checkin_res.json()
            room_num = room_data["room_number"]
            assert room_num in [305, 306], f"Unexpected room allocated: {room_num}"
            assert room_data["status"] == "Occupied", "Room status not set to Occupied"
            print_success(f"Checked in Alice Smith to Room {room_num} (Suite, Floor {room_data['floor']})")

            # Check WebSocket events
            checkin_event = await wait_for_event(ws, "guest_checked_in")
            assert checkin_event["room_number"] == room_num
            assert checkin_event["guest_name"] == "Alice Smith"
            print_success("Received 'guest_checked_in' event via WebSocket")

            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Occupied"
            print_success("Received 'room_status_changed' (Occupied) event via WebSocket")

            # 2. Test Room Service Order
            print_step("2. Testing In-Room Dining Order...")
            order_items = [
                {"name": "Gourmet Burger", "price": 15.00, "quantity": 1},
                {"name": "Pepperoni Pizza", "price": 18.00, "quantity": 1}
            ]
            order_res = await client.post(
                f"{ROOM_SERVICE_URL}/orders",
                params={"room_number": room_num},
                json=order_items
            )
            assert order_res.status_code == 200, "Order placement failed"
            order_data = order_res.json()
            order_id = order_data["order_id"]
            assert order_data["total_price"] == 33.00, "Incorrect total price calculation"
            assert order_data["status"] == "Received", "Initial status not Received"
            print_success(f"Placed food order {order_id} for Room {room_num} (Total: $33.00)")

            # Check WebSocket event
            order_event = await wait_for_event(ws, "room_service_order_placed")
            assert order_event["order_id"] == order_id
            assert order_event["total_price"] == 33.00
            print_success("Received 'room_service_order_placed' event via WebSocket")

            # Advance Order Status to Preparing
            status_res = await client.post(f"{ROOM_SERVICE_URL}/orders/{order_id}/status", params={"status": "Preparing"})
            assert status_res.status_code == 200
            event = await wait_for_event(ws, "room_service_status_changed")
            assert event["order_id"] == order_id and event["status"] == "Preparing"
            print_success("Advanced order to 'Preparing'")

            # Advance Order Status to Delivered
            status_res = await client.post(f"{ROOM_SERVICE_URL}/orders/{order_id}/status", params={"status": "Delivered"})
            assert status_res.status_code == 200
            event = await wait_for_event(ws, "room_service_status_changed")
            assert event["order_id"] == order_id and event["status"] == "Delivered"
            print_success("Advanced order to 'Delivered'")

            # 3. Test Check-out Billing & Discount
            print_step("3. Testing Guest Check-out and Billing...")
            # Suite is $300/night * 3 nights = $900
            # Food is $33.00
            # Late checkout fee = $50.00
            # Discount code: SAVE10 = 10% of room base ($90.00)
            # Expected Total = 900 + 33 + 50 - 90 = $893.00
            checkout_res = await client.post(
                f"{RECEPTION_URL}/check-out",
                params={
                    "room_number": room_num,
                    "discount_code": "SAVE10",
                    "late_checkout": True
                }
            )
            assert checkout_res.status_code == 200, "Checkout request failed"
            bill_data = checkout_res.json()
            assert bill_data["base_charge"] == 900.00
            assert bill_data["room_service_charge"] == 33.00
            assert bill_data["late_checkout_fee"] == 50.00
            assert bill_data["discount_applied"] == 90.00
            assert bill_data["total_bill"] == 893.00, f"Incorrect final bill: {bill_data['total_bill']}"
            print_success(f"Checked out Alice Smith. Final bill calculated correctly: ${bill_data['total_bill']}")

            # Check WebSocket events
            vacated_event = await wait_for_event(ws, "room_vacated")
            assert vacated_event["room_number"] == room_num
            assert vacated_event["total_bill"] == 893.00
            print_success("Received 'room_vacated' event via WebSocket")

            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Dirty"
            print_success("Room status correctly transitioned to Dirty")

            # 4. Test Housekeeping Queue
            print_step("4. Testing Housekeeping Queue Progression...")
            # Verify room is in queue
            hk_queue_res = await client.get(f"{HOUSEKEEPING_URL}/queue")
            assert hk_queue_res.status_code == 200
            hk_queue = hk_queue_res.json()
            room_task = next((t for t in hk_queue if t["room_number"] == room_num), None)
            assert room_task is not None, "Room not automatically added to cleaning queue"
            assert room_task["status"] == "Dirty"
            print_success("Room automatically queued in Housekeeping")

            # Assign housekeeper
            assign_res = await client.post(
                f"{HOUSEKEEPING_URL}/queue/{room_num}/assign",
                params={"housekeeper_name": "Clara"}
            )
            assert assign_res.status_code == 200
            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Cleaning"
            print_success("Assigned housekeeper Clara. Room transitioned to Cleaning")

            # Complete cleaning
            complete_res = await client.post(f"{HOUSEKEEPING_URL}/queue/{room_num}/complete")
            assert complete_res.status_code == 200
            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Clean"
            print_success("Completed cleaning. Room transitioned back to Clean")

            # 5. Test Maintenance Issue
            print_step("5. Testing Maintenance Service...")
            maint_res = await client.post(
                f"{MAINTENANCE_URL}/issues",
                params={
                    "room_number": room_num,
                    "description": "Leaky faucet in bathroom",
                    "urgency": "Medium"
                }
            )
            assert maint_res.status_code == 200
            issue_data = maint_res.json()
            issue_id = issue_data["issue_id"]
            
            # Check room transitioned to Maintenance
            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Maintenance"
            print_success("Reported leaky faucet. Room status set to Maintenance")

            # Assign technician
            assign_tech_res = await client.post(
                f"{MAINTENANCE_URL}/issues/{issue_id}/assign",
                params={"assigned_technician": "Dave"}
            )
            assert assign_tech_res.status_code == 200
            maint_event = await wait_for_event(ws, "maintenance_status_changed")
            assert maint_event["issue_id"] == issue_id and maint_event["status"] == "Assigned"
            print_success("Assigned technician Dave to ticket")

            # Resolve issue
            resolve_res = await client.post(f"{MAINTENANCE_URL}/issues/{issue_id}/resolve")
            assert resolve_res.status_code == 200
            
            maint_event = await wait_for_event(ws, "maintenance_status_changed")
            assert maint_event["issue_id"] == issue_id and maint_event["status"] == "Resolved"
            print_success("Resolved maintenance issue")

            status_event = await wait_for_event(ws, "room_status_changed")
            assert status_event["room_number"] == room_num
            assert status_event["status"] == "Clean"
            print_success("Room status correctly reset back to Clean")

    print_step("\nALL INTEGRATION TESTS PASSED SUCCESSFULLY!")

if __name__ == "__main__":
    asyncio.run(run_tests())
