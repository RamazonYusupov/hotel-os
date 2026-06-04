import subprocess
import sys
import time
import threading
import logging
import signal

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("Launcher")

# Service Configurations
SERVICES = {
    "Broker": [sys.executable, "-m", "uvicorn", "services.broker.main:app", "--host", "127.0.0.1", "--port", "8000", "--log-level", "warning"],
    "Reception": [sys.executable, "-m", "uvicorn", "services.reception.main:app", "--host", "127.0.0.1", "--port", "8001", "--log-level", "warning"],
    "RoomService": [sys.executable, "-m", "uvicorn", "services.room_service.main:app", "--host", "127.0.0.1", "--port", "8002", "--log-level", "warning"],
    "Maintenance": [sys.executable, "-m", "uvicorn", "services.maintenance.main:app", "--host", "127.0.0.1", "--port", "8003", "--log-level", "warning"],
    "Housekeeping": [sys.executable, "-m", "uvicorn", "services.housekeeping.main:app", "--host", "127.0.0.1", "--port", "8004", "--log-level", "warning"]
}

processes = {}
running = True

def start_service(name):
    cmd = SERVICES[name]
    logger.info(f"Starting {name} service: {' '.join(cmd)}")
    try:
        # Start process
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        processes[name] = proc
        
        # Start a thread to read and log output for this service
        threading.Thread(target=log_stream, args=(name, proc), daemon=True).start()
    except Exception as e:
        logger.error(f"Failed to start service {name}: {e}")

def log_stream(name, proc):
    """Streams standard output of child process to main logger."""
    for line in iter(proc.stdout.readline, ""):
        if line:
            print(f"[{name}] {line.strip()}")
    proc.stdout.close()

def monitor_services():
    global running
    while running:
        time.sleep(2)
        if not running:
            break
        
        for name in list(SERVICES.keys()):
            proc = processes.get(name)
            if proc is None:
                logger.warning(f"Service {name} is not running. Restarting...")
                start_service(name)
                continue
                
            retcode = proc.poll()
            if retcode is not None:
                logger.error(f"Service {name} has stopped (Exit code: {retcode}). Restarting...")
                start_service(name)

def shutdown():
    global running
    running = False
    logger.info("Shutdown signal received. Stopping all services...")
    for name, proc in list(processes.items()):
        logger.info(f"Terminating {name} (PID: {proc.pid})...")
        proc.terminate()
    
    # Wait for processes to exit, kill if necessary
    for name, proc in list(processes.items()):
        try:
            proc.wait(timeout=3)
            logger.info(f"{name} exited cleanly.")
        except subprocess.TimeoutExpired:
            logger.warning(f"{name} did not exit in time. Killing...")
            proc.kill()
            logger.info(f"{name} killed.")

def signal_handler(sig, frame):
    shutdown()
    sys.exit(0)

if __name__ == "__main__":
    # Handle termination signals
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    logger.info("Initializing HotelOS CRM Microservices Launcher...")
    
    # Start all services
    for name in SERVICES.keys():
        start_service(name)
        time.sleep(1) # Small gap between starts to lessen CPU load

    # Start the monitoring loop in a background thread
    monitor_thread = threading.Thread(target=monitor_services, daemon=True)
    monitor_thread.start()

    logger.info("All services started. Admin Dashboard is available at http://127.0.0.1:8000")
    logger.info("Press Ctrl+C to terminate all services.")

    # Keep main thread alive
    while True:
        try:
            time.sleep(1)
        except KeyboardInterrupt:
            shutdown()
            break
