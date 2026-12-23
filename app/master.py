import json
import os
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from flask import Flask, jsonify, request

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = str(BASE_DIR / "scheduler.db")
WORKER_SCRIPT = str(BASE_DIR / "worker.py")

CLAIM_LOCK = threading.Lock()
PROC_LOCK = threading.Lock()
MANAGED_WORKERS: dict[str, subprocess.Popen] = {}
EXECUTION_ENABLED = False

app = Flask(__name__)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS workers (
                worker_id TEXT PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'staged',
                last_heartbeat TEXT NOT NULL,
                current_task_id INTEGER,
                tasks_completed INTEGER NOT NULL DEFAULT 0
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_type TEXT NOT NULL,
                payload INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                worker_id TEXT,
                result TEXT,
                error TEXT,
                created_at TEXT NOT NULL,
                started_at TEXT,
                finished_at TEXT,
                duration_ms REAL
            )
        """)
        conn.commit()


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>PDC Distributed Task Scheduler</title>
  <style>
    :root {
      --bg: #f4f6f9;
      --surface: #ffffff;
      --surface-subtle: #f8fafc;
      --border: #e2e8f0;
      --text: #0f172a;
      --muted: #64748b;
      --primary: #0f172a;
      --primary-hover: #1e293b;
      --success: #15803d;
      --success-bg: #dcfce7;
      --danger: #b91c1c;
      --danger-bg: #fee2e2;
      --warn: #b45309;
      --warn-bg: #fef3c7;
      --info: #1d4ed8;
      --info-bg: #dbeafe;
      --radius: 12px;
    }

    * { box-sizing: border-box; }

    body {
      font-family: "Segoe UI", system-ui, -apple-system, Arial, sans-serif;
      margin: 0;
      padding: 28px 20px 48px;
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
    }

    .container {
      max-width: 1080px;
      margin: 0 auto;
    }

    .header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      margin-bottom: 20px;
      flex-wrap: wrap;
    }

    .header h2 {
      margin: 0;
      font-size: 22px;
      font-weight: 700;
      letter-spacing: -0.02em;
    }

    .subtitle {
      margin: 4px 0 0;
      color: var(--muted);
      font-size: 13.5px;
    }

    .live-pill {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 6px 12px;
      border-radius: 999px;
      font-size: 12.5px;
      font-weight: 600;
      background: var(--surface);
      border: 1px solid var(--border);
    }

    .dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: var(--muted);
    }

    .dot.running {
      background: #16a34a;
      box-shadow: 0 0 0 4px rgba(22, 163, 74, 0.16);
    }

    .cards {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(145px, 1fr));
      gap: 12px;
      margin-bottom: 20px;
    }

    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 14px 16px;
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    }

    .card b {
      display: block;
      font-size: 11.5px;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--muted);
      margin-bottom: 6px;
    }

    .card div {
      font-size: 22px;
      font-weight: 700;
    }

    .tabs {
      display: inline-flex;
      gap: 6px;
      padding: 5px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      margin-bottom: 16px;
      flex-wrap: wrap;
    }

    .tab-btn {
      padding: 8px 16px;
      border-radius: 8px;
      border: none;
      background: transparent;
      color: var(--muted);
      font-weight: 600;
      font-size: 13.5px;
      cursor: pointer;
      transition: all 0.15s ease;
    }

    .tab-btn:hover {
      color: var(--text);
      background: var(--surface-subtle);
    }

    .tab-btn.active {
      background: var(--primary);
      color: #fff;
    }

    .panel {
      display: none;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 20px;
      box-shadow: 0 1px 3px rgba(15, 23, 42, 0.05);
    }

    .panel.active { display: block; }

    .panel h3 {
      margin: 0 0 14px;
      font-size: 16px;
      font-weight: 650;
    }

    .panel h4 {
      margin: 22px 0 8px;
      font-size: 14px;
      font-weight: 650;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.04em;
    }

    .controls {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }

    .field-group {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      margin-bottom: 12px;
    }

    label {
      font-size: 12px;
      font-weight: 600;
      color: var(--muted);
      display: flex;
      flex-direction: column;
      gap: 4px;
    }

    input, select {
      padding: 9px 11px;
      border-radius: 8px;
      border: 1px solid #cbd5e1;
      background: var(--surface);
      color: var(--text);
      font-size: 13.5px;
      min-width: 120px;
    }

    input:focus, select:focus {
      outline: 2px solid rgba(15, 23, 42, 0.18);
      border-color: var(--primary);
    }

    button {
      padding: 9px 14px;
      cursor: pointer;
      border-radius: 8px;
      border: 1px solid var(--primary);
      background: var(--primary);
      color: #fff;
      font-size: 13.5px;
      font-weight: 600;
      transition: transform 0.05s ease, opacity 0.15s ease, background 0.15s ease;
    }

    button:hover { background: var(--primary-hover); }
    button:active { transform: translateY(1px); }

    button.secondary {
      background: var(--surface);
      color: var(--text);
      border-color: #cbd5e1;
    }
    button.secondary:hover { background: var(--surface-subtle); }

    button.success {
      background: var(--success);
      border-color: var(--success);
      color: #fff;
    }
    button.success:hover { opacity: 0.92; }

    button.danger {
      background: var(--surface);
      border-color: #fecaca;
      color: var(--danger);
    }
    button.danger:hover { background: var(--danger-bg); }

    .note {
      margin-top: 12px;
      padding: 10px 12px;
      border-radius: 8px;
      background: var(--surface-subtle);
      border: 1px solid var(--border);
      color: var(--muted);
      font-size: 13px;
    }

    .table-wrap {
      width: 100%;
      overflow-x: auto;
      margin-top: 10px;
      border: 1px solid var(--border);
      border-radius: 10px;
    }

    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 13.5px;
    }

    th {
      background: var(--surface-subtle);
      color: var(--muted);
      font-size: 11.5px;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      padding: 10px 12px;
      text-align: left;
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }

    td {
      padding: 10px 12px;
      border-bottom: 1px solid #f1f5f9;
      vertical-align: middle;
    }

    tbody tr:last-child td { border-bottom: none; }
    tbody tr:hover { background: #fafbfd; }

    .badge {
      display: inline-block;
      padding: 3px 9px;
      border-radius: 999px;
      font-size: 11.5px;
      font-weight: 700;
      text-transform: lowercase;
    }

    .st-completed, .st-idle { background: var(--success-bg); color: var(--success); }
    .st-running, .st-busy { background: var(--info-bg); color: var(--info); }
    .st-pending, .st-staged { background: var(--warn-bg); color: var(--warn); }
    .st-failed, .st-offline { background: var(--danger-bg); color: var(--danger); }

    .mono { font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 12.5px; }
    .empty { text-align: center; color: var(--muted); padding: 22px; }
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <div>
        <h2>Distributed Task Scheduler</h2>
        <p class="subtitle">Master–worker queue monitor, batch submission, and live execution control</p>
      </div>
      <div class="live-pill">
        <span class="dot" id="liveDot"></span>
        <span id="liveText">PAUSED</span>
      </div>
    </div>

    <div class="cards" id="summary"></div>

    <div class="tabs">
      <button class="tab-btn active" id="btn-submit" onclick="showTab('submit')">Submit Batch</button>
      <button class="tab-btn" id="btn-workers" onclick="showTab('workers')">Workers</button>
      <button class="tab-btn" id="btn-tasks" onclick="showTab('tasks')">Tasks</button>
      <button class="tab-btn" id="btn-logs" onclick="showTab('logs')">Logs</button>
    </div>

    <!-- TAB 1: SUBMIT BATCH -->
    <div class="panel active" id="tab-submit">
      <h3>Step 1 · Add Tasks (Stays Pending Until Execution Starts)</h3>
      <div class="field-group">
        <label>
          Workload Type
          <select id="taskType">
            <option value="prime_count">prime_count</option>
            <option value="fibonacci">fibonacci</option>
            <option value="range_sum">range_sum</option>
          </select>
        </label>
        <label>
          Payload
          <input id="payload" type="number" value="250000" />
        </label>
        <label>
          Task Count
          <input id="count" type="number" value="2" min="1" max="100" />
        </label>
      </div>
      <div class="controls">
        <button onclick="submitBatch()">Add Tasks</button>
        <button class="secondary" onclick="submitNormalBatch()">Add 6 Normal Tasks (2 Prime, 2 Fib, 2 Sum)</button>
        <button class="danger" onclick="clearTasks()">Clear Tasks</button>
      </div>
      <div class="note" id="submitMsg">Tip: Add your 6 tasks first, switch to Workers, add 3 workers, then click Start Execution.</div>
    </div>

    <!-- TAB 2: WORKERS -->
    <div class="panel" id="tab-workers">
      <h3>Step 2 &amp; 3 · Stage Workers, Then Start All Together</h3>
      <div class="controls">
        <button class="secondary" onclick="addWorker()">+ Add 1 Worker</button>
        <button class="success" onclick="startExecution()">Start Execution (Run All Workers)</button>
        <button class="danger" onclick="stopWorkers()">Stop Workers</button>
        <button class="secondary" onclick="clearWorkers()">Delete Offline Workers</button>
        <button class="danger" onclick="resetAll()">Reset All (Clean Slate)</button>
      </div>
      <div class="note" id="workerMsg">Execution is currently PAUSED.</div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Worker ID</th><th>Status</th><th>Current Task</th><th>Completed</th><th>Last Heartbeat</th></tr></thead>
          <tbody id="workersBody"></tbody>
        </table>
      </div>
    </div>

    <!-- TAB 3: TASKS -->
    <div class="panel" id="tab-tasks">
      <h3>Tasks (Latest 50)</h3>
      <div class="table-wrap">
        <table>
          <thead><tr><th>ID</th><th>Type</th><th>Payload</th><th>Status</th><th>Worker</th><th>Duration (ms)</th><th>Result / Error</th></tr></thead>
          <tbody id="tasksBody"></tbody>
        </table>
      </div>
    </div>

    <!-- TAB 4: LOGS -->
    <div class="panel" id="tab-logs">
      <h3>Execution Logs</h3>
      <div class="note" id="logSummary">Total Workers: 0 · Total Assigned Tasks: 0</div>

      <h4>Worker Task Counts</h4>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Worker</th><th>Status</th><th>Tasks Got</th><th>Completed</th><th>Failed</th><th>Total Time (ms)</th></tr></thead>
          <tbody id="workerLogsBody"></tbody>
        </table>
      </div>

      <h4>Task Assignment Log (Latest 100)</h4>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Task</th><th>Worker</th><th>Type</th><th>Payload</th><th>Status</th><th>Duration (ms)</th></tr></thead>
          <tbody id="taskLogsBody"></tbody>
        </table>
      </div>
    </div>
  </div>

<script>
let currentTab = 'submit';
function showTab(name) {
  currentTab = name;
  for (const t of ['submit', 'workers', 'tasks', 'logs']) {
    document.getElementById('tab-' + t).classList.toggle('active', t === name);
    document.getElementById('btn-' + t).classList.toggle('active', t === name);
  }
  refresh();
}

function badge(status) {
  const s = String(status || 'unknown').toLowerCase();
  return `<span class="badge st-${s}">${s}</span>`;
}

function shortTime(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleTimeString();
}

async function submitBatch() {
  const task_type = document.getElementById('taskType').value;
  const payload = parseInt(document.getElementById('payload').value, 10);
  const count = parseInt(document.getElementById('count').value, 10);
  const tasks = Array.from({length: count}, () => ({task_type, payload}));
  const res = await fetch('/api/tasks', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({tasks})
  });
  const data = await res.json();
  document.getElementById('submitMsg').innerText = `Added ${data.count ?? 0} pending task(s).`;
  refresh();
}

async function submitNormalBatch() {
  const tasks = [
    {task_type: 'prime_count', payload: 250000},
    {task_type: 'prime_count', payload: 250000},
    {task_type: 'fibonacci', payload: 12000},
    {task_type: 'fibonacci', payload: 12000},
    {task_type: 'range_sum', payload: 5000000},
    {task_type: 'range_sum', payload: 5000000},
  ];
  await fetch('/api/tasks', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({tasks})
  });
  document.getElementById('submitMsg').innerText = 'Added 6 normal pending tasks (2 prime_count, 2 fibonacci, 2 range_sum).';
  refresh();
}

async function clearTasks() {
  await fetch('/api/tasks/clear', {method: 'POST'});
  document.getElementById('submitMsg').innerText = 'Cleared all tasks.';
  refresh();
}

async function addWorker() {
  const res = await fetch('/api/workers/add', {method: 'POST'});
  const data = await res.json();
  document.getElementById('workerMsg').innerText = `Staged ${data.worker_id}. Click Start Execution when ready.`;
  refresh();
}

async function startExecution() {
  const res = await fetch('/api/execution/start', {method: 'POST'});
  const data = await res.json();
  document.getElementById('workerMsg').innerText =
    `RUNNING! Started workers: ${(data.started || []).join(', ') || 'already running'}`;
  refresh();
}

async function stopWorkers() {
  const res = await fetch('/api/workers/stop', {method: 'POST'});
  const data = await res.json();
  document.getElementById('workerMsg').innerText =
    `PAUSED / STOPPED: ${(data.stopped || []).join(', ')}`;
  refresh();
}

async function clearWorkers() {
  const res = await fetch('/api/workers/clear', {method: 'POST'});
  const data = await res.json();
  document.getElementById('workerMsg').innerText = `Deleted ${data.deleted_count ?? 0} offline worker(s).`;
  refresh();
}

async function resetAll() {
  await fetch('/api/reset', {method: 'POST'});
  document.getElementById('workerMsg').innerText = 'Reset complete. Execution is PAUSED.';
  refresh();
}

async function refresh() {
  const res = await fetch('/api/state');
  const data = await res.json();
  const c = data.counts;

  const isRunning = Boolean(data.execution_enabled);
  document.getElementById('liveDot').classList.toggle('running', isRunning);
  document.getElementById('liveText').innerText = isRunning ? 'RUNNING' : 'PAUSED';

  document.getElementById('summary').innerHTML = `
    <div class="card"><b>Execution</b><div>${isRunning ? 'RUNNING' : 'PAUSED'}</div></div>
    <div class="card"><b>Pending</b><div>${c.pending || 0}</div></div>
    <div class="card"><b>Running</b><div>${c.running || 0}</div></div>
    <div class="card"><b>Completed</b><div>${c.completed || 0}</div></div>
    <div class="card"><b>Failed</b><div>${c.failed || 0}</div></div>
    <div class="card"><b>Workers</b><div>${data.workers.length}</div></div>
  `;

  document.getElementById('workersBody').innerHTML = data.workers.length
    ? data.workers.map(w => `
        <tr>
          <td class="mono">${w.worker_id}</td>
          <td>${badge(w.status)}</td>
          <td class="mono">${w.current_task_id ?? '-'}</td>
          <td>${w.tasks_completed}</td>
          <td class="mono">${shortTime(w.last_heartbeat)}</td>
        </tr>
      `).join('')
    : `<tr><td colspan="5" class="empty">No workers staged yet. Click "+ Add 1 Worker" to begin.</td></tr>`;

  document.getElementById('tasksBody').innerHTML = data.tasks.length
    ? data.tasks.map(t => `
        <tr>
          <td class="mono">#${t.id}</td>
          <td class="mono">${t.task_type}</td>
          <td class="mono">${t.payload}</td>
          <td>${badge(t.status)}</td>
          <td class="mono">${t.worker_id ?? '-'}</td>
          <td class="mono">${t.duration_ms != null ? t.duration_ms.toFixed(1) : '-'}</td>
          <td class="mono">${t.error ? '<span style="color:#b91c1c">' + t.error + '</span>' : (t.result ?? '-')}</td>
        </tr>
      `).join('')
    : `<tr><td colspan="7" class="empty">No tasks submitted yet.</td></tr>`;

  const logs = data.logs || { worker_stats: [], assignment_logs: [], total_workers: 0, total_assigned: 0 };
  document.getElementById('logSummary').innerText =
    `Total Workers: ${logs.total_workers} · Total Assigned Tasks: ${logs.total_assigned}`;

  document.getElementById('workerLogsBody').innerHTML = logs.worker_stats.length
    ? logs.worker_stats.map(w => `
        <tr>
          <td class="mono">${w.worker_id}</td>
          <td>${badge(w.status)}</td>
          <td class="mono">${w.tasks_got}</td>
          <td class="mono">${w.completed}</td>
          <td class="mono">${w.failed}</td>
          <td class="mono">${Number(w.total_duration_ms || 0).toFixed(1)}</td>
        </tr>
      `).join('')
    : `<tr><td colspan="6" class="empty">No worker logs yet.</td></tr>`;

  document.getElementById('taskLogsBody').innerHTML = logs.assignment_logs.length
    ? logs.assignment_logs.map(row => `
        <tr>
          <td class="mono">#${row.id}</td>
          <td class="mono">${row.worker_id}</td>
          <td class="mono">${row.task_type}</td>
          <td class="mono">${row.payload}</td>
          <td>${badge(row.status)}</td>
          <td class="mono">${row.duration_ms != null ? Number(row.duration_ms).toFixed(1) : '-'}</td>
        </tr>
      `).join('')
    : `<tr><td colspan="6" class="empty">No tasks have been assigned to workers yet.</td></tr>`;
}

refresh();
setInterval(refresh, 500);
</script>
</body>
</html>
"""

@app.get("/")
def dashboard():
    return DASHBOARD_HTML


@app.post("/api/workers/add")
def add_worker():
    with get_conn() as conn:
        existing = {
            r["worker_id"]
            for r in conn.execute("SELECT worker_id FROM workers").fetchall()
        }
        n = 1
        while f"worker-{n}" in existing:
            n += 1
        wid = f"worker-{n}"
        conn.execute("""
            INSERT INTO workers (worker_id, status, last_heartbeat, current_task_id, tasks_completed)
            VALUES (?, 'staged', ?, NULL, 0)
        """, (wid, now_iso()))
        conn.commit()
    return jsonify({"ok": True, "worker_id": wid})


@app.post("/api/execution/start")
def start_execution():
    global EXECUTION_ENABLED
    with get_conn() as conn:
        rows = conn.execute("""
            SELECT worker_id FROM workers
            WHERE status IN ('staged', 'offline', 'idle')
            ORDER BY worker_id ASC
        """).fetchall()
        worker_ids = [r["worker_id"] for r in rows]

    started = []
    with PROC_LOCK:
        EXECUTION_ENABLED = True
        for wid in worker_ids:
            existing = MANAGED_WORKERS.get(wid)
            if existing is not None and existing.poll() is None:
                continue
            creation_flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            proc = subprocess.Popen(
                [sys.executable, WORKER_SCRIPT, "--id", wid, "--master", "http://127.0.0.1:5000"],
                cwd=str(BASE_DIR),
                creationflags=creation_flags,
            )
            MANAGED_WORKERS[wid] = proc
            started.append(wid)

    return jsonify({"ok": True, "execution_enabled": True, "started": started})


@app.post("/api/workers/clear")
def clear_workers():
    with PROC_LOCK:
        alive_ids = {wid for wid, proc in MANAGED_WORKERS.items() if proc.poll() is None}
    with get_conn() as conn:
        if alive_ids:
            placeholders = ",".join("?" for _ in alive_ids)
            cur = conn.execute(
                f"DELETE FROM workers WHERE status = 'offline' AND worker_id NOT IN ({placeholders})",
                tuple(alive_ids),
            )
        else:
            cur = conn.execute("DELETE FROM workers WHERE status = 'offline'")
        conn.commit()
    return jsonify({"ok": True, "deleted_count": cur.rowcount})


@app.post("/api/workers/stop")
def stop_workers():
    global EXECUTION_ENABLED
    stopped = []
    with PROC_LOCK:
        EXECUTION_ENABLED = False
        for wid, proc in list(MANAGED_WORKERS.items()):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
            stopped.append(wid)
            del MANAGED_WORKERS[wid]

    with get_conn() as conn:
        conn.execute("UPDATE workers SET status = 'offline', current_task_id = NULL")
        conn.execute("UPDATE tasks SET status = 'pending', worker_id = NULL WHERE status = 'running'")
        conn.commit()

    return jsonify({"stopped": stopped})


@app.post("/api/reset")
def reset_all():
    stop_workers()
    with get_conn() as conn:
        conn.execute("DELETE FROM tasks")
        conn.execute("DELETE FROM workers")
        try:
            conn.execute("DELETE FROM sqlite_sequence WHERE name = 'tasks'")
        except sqlite3.OperationalError:
            pass
        conn.commit()
    return jsonify({"ok": True})


@app.post("/api/workers/register")
def register_worker():
    data = request.get_json(force=True) or {}
    worker_id = str(data.get("worker_id", "")).strip()
    if not worker_id:
        return jsonify({"error": "worker_id is required"}), 400

    with get_conn() as conn:
        conn.execute("""
            INSERT INTO workers (worker_id, status, last_heartbeat, current_task_id)
            VALUES (?, 'idle', ?, NULL)
            ON CONFLICT(worker_id) DO UPDATE SET
                status = 'idle',
                last_heartbeat = excluded.last_heartbeat
        """, (worker_id, now_iso()))
        conn.commit()
    return jsonify({"ok": True, "worker_id": worker_id})


@app.post("/api/workers/heartbeat")
def heartbeat():
    data = request.get_json(force=True) or {}
    worker_id = str(data.get("worker_id", "")).strip()
    if not worker_id:
        return jsonify({"error": "worker_id is required"}), 400

    with get_conn() as conn:
        conn.execute("UPDATE workers SET last_heartbeat = ? WHERE worker_id = ?", (now_iso(), worker_id))
        conn.commit()
    return jsonify({"ok": True})


@app.post("/api/tasks")
def submit_tasks():
    data = request.get_json(force=True) or {}
    items = data.get("tasks", [])
    if not isinstance(items, list) or not items:
        return jsonify({"error": "Provide a non-empty 'tasks' list"}), 400

    created_ids = []
    ts = now_iso()
    with get_conn() as conn:
        for item in items:
            task_type = item.get("task_type")
            payload = item.get("payload")
            if task_type not in {"prime_count", "fibonacci", "range_sum"}:
                return jsonify({"error": f"Invalid task_type: {task_type}"}), 400
            if not isinstance(payload, int) or isinstance(payload, bool):
                return jsonify({"error": "payload must be an integer"}), 400

            cur = conn.execute("""
                INSERT INTO tasks (task_type, payload, status, created_at)
                VALUES (?, ?, 'pending', ?)
            """, (task_type, payload, ts))
            created_ids.append(cur.lastrowid)
        conn.commit()

    return jsonify({"created_ids": created_ids, "count": len(created_ids)}), 201


@app.post("/api/tasks/claim")
def claim_task():
    with PROC_LOCK:
        if not EXECUTION_ENABLED:
            return jsonify({"task": None, "paused": True})

    data = request.get_json(force=True) or {}
    worker_id = str(data.get("worker_id", "")).strip()
    if not worker_id:
        return jsonify({"error": "worker_id is required"}), 400

    with CLAIM_LOCK:
        conn = get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("""
                SELECT id, task_type, payload FROM tasks
                WHERE status = 'pending'
                ORDER BY id ASC
                LIMIT 1
            """).fetchone()

            if row is None:
                conn.commit()
                return jsonify({"task": None})

            ts = now_iso()
            conn.execute("""
                UPDATE tasks
                SET status = 'running', worker_id = ?, started_at = ?
                WHERE id = ? AND status = 'pending'
            """, (worker_id, ts, row["id"]))

            conn.execute("""
                UPDATE workers
                SET status = 'busy', current_task_id = ?, last_heartbeat = ?
                WHERE worker_id = ?
            """, (row["id"], ts, worker_id))
            conn.commit()

            return jsonify({
                "task": {
                    "id": row["id"],
                    "task_type": row["task_type"],
                    "payload": row["payload"],
                }
            })
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


@app.post("/api/tasks/<int:task_id>/result")
def report_result(task_id: int):
    data = request.get_json(force=True) or {}
    worker_id = str(data.get("worker_id", "")).strip()
    ok = bool(data.get("ok", False))
    duration_ms = float(data.get("duration_ms", 0.0))
    ts = now_iso()

    with get_conn() as conn:
        if ok:
            result_str = json.dumps(data.get("result"))
            conn.execute("""
                UPDATE tasks
                SET status = 'completed', worker_id = ?, result = ?, error = NULL,
                    finished_at = ?, duration_ms = ?
                WHERE id = ?
            """, (worker_id, result_str, ts, duration_ms, task_id))
            conn.execute("""
                UPDATE workers
                SET status = 'idle', current_task_id = NULL, last_heartbeat = ?,
                    tasks_completed = tasks_completed + 1
                WHERE worker_id = ?
            """, (ts, worker_id))
        else:
            err_str = str(data.get("error", "Unknown worker error"))
            conn.execute("""
                UPDATE tasks
                SET status = 'failed', worker_id = ?, error = ?,
                    finished_at = ?, duration_ms = ?
                WHERE id = ?
            """, (worker_id, err_str, ts, duration_ms, task_id))
            conn.execute("""
                UPDATE workers
                SET status = 'idle', current_task_id = NULL, last_heartbeat = ?
                WHERE worker_id = ?
            """, (ts, worker_id))
        conn.commit()

    return jsonify({"ok": True})


@app.post("/api/tasks/clear")
def clear_tasks():
    with get_conn() as conn:
        conn.execute("DELETE FROM tasks")
        conn.execute("UPDATE workers SET current_task_id = NULL, status = 'idle' WHERE status = 'busy'")
        conn.commit()
    return jsonify({"ok": True})


@app.get("/api/state")
def get_state():
    with get_conn() as conn:
        rows = conn.execute("SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status").fetchall()
        counts = {r["status"]: r["cnt"] for r in rows}

        workers = [dict(r) for r in conn.execute("""
            SELECT worker_id, status, last_heartbeat, current_task_id, tasks_completed
            FROM workers ORDER BY worker_id ASC
        """).fetchall()]

        tasks = [dict(r) for r in conn.execute("""
            SELECT id, task_type, payload, status, worker_id, result, error, duration_ms
            FROM tasks ORDER BY id DESC LIMIT 50
        """).fetchall()]

        worker_stats = [dict(r) for r in conn.execute("""
            SELECT
                w.worker_id,
                w.status,
                COUNT(t.id) AS tasks_got,
                SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END) AS completed,
                SUM(CASE WHEN t.status = 'failed' THEN 1 ELSE 0 END) AS failed,
                COALESCE(SUM(t.duration_ms), 0.0) AS total_duration_ms
            FROM workers w
            LEFT JOIN tasks t ON t.worker_id = w.worker_id
            GROUP BY w.worker_id, w.status
            ORDER BY w.worker_id ASC
        """).fetchall()]

        assignment_logs = [dict(r) for r in conn.execute("""
            SELECT id, worker_id, task_type, payload, status, duration_ms
            FROM tasks
            WHERE worker_id IS NOT NULL
            ORDER BY id DESC LIMIT 100
        """).fetchall()]

        total_assigned = conn.execute("""
            SELECT COUNT(*) AS cnt FROM tasks WHERE worker_id IS NOT NULL
        """).fetchone()["cnt"]

    return jsonify({
        "execution_enabled": EXECUTION_ENABLED,
        "counts": counts,
        "workers": workers,
        "tasks": tasks,
        "logs": {
            "total_workers": len(workers),
            "total_assigned": total_assigned,
            "worker_stats": worker_stats,
            "assignment_logs": assignment_logs,
        },
    })

if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=5000, threaded=True)