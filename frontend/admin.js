let rooms = [];
let orders = [];
let issues = [];
let housekeepingQueue = [];
let socket = null;

// Service ports
const BROKER_API = "http://localhost:8000/api";
const RECEPTION_API = "http://localhost:8001";
const ROOM_SERVICE_API = "http://localhost:8002";
const MAINTENANCE_API = "http://localhost:8003";
const HOUSEKEEPING_API = "http://localhost:8004";

// Initial load
window.addEventListener("DOMContentLoaded", async () => {
  await fetchAllData();
  initWebSocket();
});

async function fetchAllData() {
  try {
    const [roomsRes, ordersRes, issuesRes, hkRes, eventsRes] = await Promise.allSettled([
      fetch(`${RECEPTION_API}/rooms`).then(r => r.json()),
      fetch(`${ROOM_SERVICE_API}/orders`).then(r => r.json()),
      fetch(`${MAINTENANCE_API}/issues`).then(r => r.json()),
      fetch(`${HOUSEKEEPING_API}/queue`).then(r => r.json()),
      fetch(`${BROKER_API}/events`).then(r => r.json())
    ]);

    if (roomsRes.status === "fulfilled") rooms = roomsRes.value;
    if (ordersRes.status === "fulfilled") orders = ordersRes.value;
    if (issuesRes.status === "fulfilled") issues = issuesRes.value;
    if (hkRes.status === "fulfilled") housekeepingQueue = hkRes.value;

    if (eventsRes.status === "fulfilled") {
      eventsRes.value.forEach(evt => appendEventLog(evt.topic, evt.payload, evt.timestamp));
    }

    renderAll();
  } catch (err) {
    console.error("Error fetching initial dashboard data:", err);
  }
}

function initWebSocket() {
  const wsUrl = `ws://${window.location.host}/ws`;
  console.log("Connecting admin dashboard to broker at:", wsUrl);
  socket = new WebSocket(wsUrl);

  socket.onopen = () => {
    console.log("WebSocket connected to broker.");
    socket.send(JSON.stringify({ type: "subscribe", topic: "*" }));
  };

  socket.onmessage = (event) => {
    try {
      const data = jsonParseOrNull(event.data);
      if (!data) return;

      const { topic, payload, timestamp } = data;
      appendEventLog(topic, payload, timestamp);
      handleIncomingEvent(topic, payload);
    } catch (e) {
      console.error("Error parsing socket message:", e);
    }
  };

  socket.onclose = () => {
    console.warn("WebSocket closed. Attempting to reconnect in 3 seconds...");
    setTimeout(initWebSocket, 3000);
  };
}

function jsonParseOrNull(str) {
  try { return JSON.parse(str); } catch (e) { return null; }
}

function handleIncomingEvent(topic, payload) {
  if (topic === "guest_checked_in") {
    const room = rooms.find(r => r.room_number === payload.room_number);
    if (room) {
      room.status = "Occupied";
      room.guest_name = payload.guest_name;
      room.nights = payload.nights;
    }
  } 
  
  else if (topic === "room_vacated") {
    const room = rooms.find(r => r.room_number === payload.room_number);
    if (room) {
      room.status = "Dirty";
      room.guest_name = null;
      room.nights = null;
    }
  } 
  
  else if (topic === "room_status_changed") {
    const room = rooms.find(r => r.room_number === payload.room_number);
    if (room) {
      room.status = payload.status;
      if (payload.status === "Clean") {
        room.guest_name = null;
        room.nights = null;
      }
    }
    
    const hkItem = housekeepingQueue.find(q => q.room_number === payload.room_number);
    if (hkItem) {
      if (payload.status === "Cleaning") hkItem.status = "Cleaning";
      if (payload.status === "Clean") hkItem.status = "Clean";
    } else if (payload.status === "Dirty") {
      housekeepingQueue.push({ room_number: payload.room_number, status: "Dirty", assigned_housekeeper: null });
    }
  } 
  
  else if (topic === "room_service_order_placed") {
    if (!orders.some(o => o.order_id === payload.order_id)) {
      orders.push(payload);
    }
  } 
  
  else if (topic === "room_service_status_changed") {
    const order = orders.find(o => o.order_id === payload.order_id);
    if (order) {
      order.status = payload.status;
    }
  } 
  
  else if (topic === "maintenance_reported") {
    if (!issues.some(i => i.issue_id === payload.issue_id)) {
      issues.push(payload);
    }
  } 
  
  else if (topic === "maintenance_status_changed") {
    const issue = issues.find(i => i.issue_id === payload.issue_id);
    if (issue) {
      issue.status = payload.status;
      if (payload.assigned_technician) {
        issue.assigned_technician = payload.assigned_technician;
      }
    }
  }

  renderAll();
}

function renderAll() {
  updateStats();
  renderRoomGrid();
  renderHousekeepingMonitor();
  renderRoomServiceMonitor();
  renderMaintenanceMonitor();
}

function updateStats() {
  const total = 24;
  const countOccupied = rooms.filter(r => r.status === "Occupied").length;
  const countDirty = rooms.filter(r => r.status === "Dirty" || r.status === "Cleaning").length;
  const countMaint = rooms.filter(r => r.status === "Maintenance").length;
  const countReady = rooms.filter(r => r.status === "Clean").length;

  document.getElementById("stat-ready-val").innerText = countReady;
  document.getElementById("stat-ready-pct").innerText = `Ready (${Math.round((countReady / total) * 100)}%)`;

  document.getElementById("stat-occupied-val").innerText = countOccupied;
  document.getElementById("stat-occupied-pct").innerText = `Occupied (${Math.round((countOccupied / total) * 100)}%)`;

  document.getElementById("stat-dirty-val").innerText = countDirty;
  document.getElementById("stat-dirty-pct").innerText = `Dirty/Cleaning (${Math.round((countDirty / total) * 100)}%)`;

  document.getElementById("stat-maintenance-val").innerText = countMaint;
  document.getElementById("stat-maintenance-pct").innerText = `Maintenance (${Math.round((countMaint / total) * 100)}%)`;
}

function renderRoomGrid() {
  const f1 = document.getElementById("floor-1-grid");
  const f2 = document.getElementById("floor-2-grid");
  const f3 = document.getElementById("floor-3-grid");

  f1.innerHTML = "";
  f2.innerHTML = "";
  f3.innerHTML = "";

  const sortedRooms = [...rooms].sort((a, b) => a.room_number - b.room_number);

  sortedRooms.forEach(room => {
    const box = document.createElement("div");
    box.className = `room-box ${room.status.toLowerCase()}`;
    box.onclick = () => showRoomDetails(room.room_number);

    box.innerHTML = `
      <span class="room-status-dot"></span>
      <div class="room-number">${room.room_number}</div>
      <div class="room-type-lbl">${room.room_type}</div>
    `;

    if (room.floor === 1) f1.appendChild(box);
    else if (room.floor === 2) f2.appendChild(box);
    else if (room.floor === 3) f3.appendChild(box);
  });
}

function showRoomDetails(roomNumber) {
  const room = rooms.find(r => r.room_number === roomNumber);
  if (!room) return;

  document.getElementById("detail-title").innerText = `Room ${room.room_number} Details`;
  document.getElementById("detail-type").innerText = room.room_type;
  document.getElementById("detail-price").innerText = room.price;
  document.getElementById("detail-status").innerText = room.status;
  document.getElementById("detail-guest").innerText = room.guest_name || "None";
  document.getElementById("detail-nights").innerText = room.nights || "0";

  const actions = document.getElementById("detail-actions");
  actions.innerHTML = `<span style="color: var(--text-muted); font-size: 0.85rem; font-style: italic;">Read-Only Monitor. Manage rooms from the Reception Dashboard.</span>`;

  document.getElementById("room-detail-panel").style.display = "block";
}

function closeDetails() {
  document.getElementById("room-detail-panel").style.display = "none";
}

// 3. Service Monitors (No Actions)
function renderHousekeepingMonitor() {
  const list = document.getElementById("housekeeping-monitor-list");
  const countBadge = document.getElementById("housekeeping-count");

  const activeTasks = housekeepingQueue.filter(t => t.status !== "Clean");
  countBadge.innerText = `${activeTasks.length} active`;

  if (housekeepingQueue.length === 0) {
    list.innerHTML = `<p style="color: var(--text-muted); font-size: 0.9rem; text-align: center; margin-top: 2rem;">No rooms in cleaning queue.</p>`;
    return;
  }

  list.innerHTML = "";
  const sorted = [...housekeepingQueue].sort((a, b) => {
    const score = { "Dirty": 1, "Cleaning": 2, "Clean": 3 };
    return score[a.status] - score[b.status];
  });

  sorted.forEach(task => {
    const item = document.createElement("div");
    item.className = "item-card";

    item.innerHTML = `
      <div class="item-desc">
        <h4>Room ${task.room_number}</h4>
        <p>${task.assigned_housekeeper ? `Staff: ${task.assigned_housekeeper}` : 'Unassigned'}</p>
      </div>
      <span class="status-badge ${task.status.toLowerCase()}">${task.status}</span>
    `;
    list.appendChild(item);
  });
}

function renderRoomServiceMonitor() {
  const list = document.getElementById("orders-monitor-list");
  const countBadge = document.getElementById("orders-count");

  const activeOrders = orders.filter(o => o.status !== "Delivered");
  countBadge.innerText = `${activeOrders.length} active`;

  if (orders.length === 0) {
    list.innerHTML = `<p style="color: var(--text-muted); font-size: 0.9rem; text-align: center; margin-top: 2rem;">No orders placed.</p>`;
    return;
  }

  list.innerHTML = "";
  const sorted = [...orders].reverse();

  sorted.forEach(order => {
    const item = document.createElement("div");
    item.className = "item-card";
    const itemNames = order.items.map(i => `${i.name} (x${i.quantity})`).join(", ");

    item.innerHTML = `
      <div class="item-desc">
        <h4>Room ${order.room_number} - $${order.total_price.toFixed(2)}</h4>
        <p>${itemNames}</p>
      </div>
      <span class="status-badge ${order.status.toLowerCase().replace(/ /g, '')}">${order.status}</span>
    `;
    list.appendChild(item);
  });
}

function renderMaintenanceMonitor() {
  const list = document.getElementById("maintenance-monitor-list");
  const countBadge = document.getElementById("maintenance-count");

  const activeIssues = issues.filter(i => i.status !== "Resolved");
  countBadge.innerText = `${activeIssues.length} active`;

  if (issues.length === 0) {
    list.innerHTML = `<p style="color: var(--text-muted); font-size: 0.9rem; text-align: center; margin-top: 2rem;">No reports filed.</p>`;
    return;
  }

  list.innerHTML = "";
  const sorted = [...issues].sort((a, b) => {
    const statusScore = { "Pending": 1, "Assigned": 2, "Resolved": 3 };
    const urgencyScore = { "High": 1, "Medium": 2, "Low": 3 };
    if (statusScore[a.status] !== statusScore[b.status]) {
      return statusScore[a.status] - statusScore[b.status];
    }
    return urgencyScore[a.urgency] - urgencyScore[b.urgency];
  });

  sorted.forEach(issue => {
    const item = document.createElement("div");
    item.className = "item-card";

    item.innerHTML = `
      <div class="item-desc">
        <h4>Room ${issue.room_number} <span class="urgency-badge ${issue.urgency.toLowerCase()}">${issue.urgency}</span></h4>
        <p>${issue.description} ${issue.assigned_technician ? `(Tech: ${issue.assigned_technician})` : ''}</p>
      </div>
      <span class="status-badge ${issue.status.toLowerCase()}">${issue.status}</span>
    `;
    list.appendChild(item);
  });
}

// 4. Developer Terminal log management
function appendEventLog(topic, payload, timestamp) {
  const terminal = document.getElementById("terminal-logs");
  const timeStr = timestamp ? new Date(timestamp).toLocaleTimeString() : new Date().toLocaleTimeString();
  
  const logId = `log-${Math.random().toString(36).substr(2, 9)}`;
  const prettyPayload = JSON.stringify(payload, null, 2);

  const logLine = document.createElement("div");
  logLine.className = `log-line event-${topic.replace(/\*/g, '').replace(/_/g, '_')}`;
  logLine.dataset.topic = topic;

  logLine.innerHTML = `
    <div class="log-header">
      <span>[${timeStr}] <span class="log-topic">${topic}</span></span>
      <span class="log-payload-toggle" onclick="togglePayload('${logId}')">▶ View Payload</span>
    </div>
    <pre class="log-payload" id="${logId}">${escapeHtml(prettyPayload)}</pre>
  `;

  terminal.appendChild(logLine);

  filterTerminalLogs();

  const autoscroll = document.getElementById("terminal-autoscroll").checked;
  if (autoscroll) {
    terminal.scrollTop = terminal.scrollHeight;
  }
}

function togglePayload(logId) {
  const el = document.getElementById(logId);
  const trigger = el.previousElementSibling.querySelector(".log-payload-toggle");
  if (el.style.display === "block") {
    el.style.display = "none";
    trigger.innerText = "▶ View Payload";
  } else {
    el.style.display = "block";
    trigger.innerText = "▼ Hide Payload";
  }
}

function filterTerminalLogs() {
  const filter = document.getElementById("terminal-filter").value;
  const lines = document.querySelectorAll("#terminal-logs .log-line");

  lines.forEach(line => {
    const topic = line.dataset.topic;
    if (filter === "all") {
      line.style.display = "flex";
    } else if (filter === "room_service") {
      line.style.display = topic.startsWith("room_service") ? "flex" : "none";
    } else if (filter === "maintenance") {
      line.style.display = topic.startsWith("maintenance") ? "flex" : "none";
    } else {
      line.style.display = topic === filter ? "flex" : "none";
    }
  });
}

function clearTerminal() {
  document.getElementById("terminal-logs").innerHTML = "";
}

function escapeHtml(text) {
  const map = {
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#039;'
  };
  return text.replace(/[&<>"']/g, m => map[m]);
}
