# Distributed Task Scheduling and Execution System

A Python-based **Master–Worker** distributed computing application built for the Parallel and Distributed Computing (PDC) course. It uses a Flask master server, a SQLite task queue, independent HTTP/JSON worker processes, and a live browser dashboard.

---

## 1. Purpose of the Project
Running many independent CPU-heavy jobs one after another on a single process takes longer and underuses available CPU resources. This project demonstrates how a central **Master** can coordinate multiple **Workers** to pull tasks dynamically, execute them in parallel across separate processes, prevent duplicate assignments, and report results and performance metrics in one place.

---

## 2. What It Actually Does
- Lets you submit batches of predefined CPU-bound workloads (`prime_count`, `fibonacci`, `range_sum`) from a web dashboard.
- Stores tasks, worker statuses, timestamps, results, errors, and execution durations in a persistent SQLite database (`scheduler.db`).
- Lets you **stage** any number of workers first (`+ Add 1 Worker`) and then launch all of them together (`Start Execution`) for a clean, controlled demo.
- Prevents two workers from claiming the same task using a mutex lock and SQLite transaction locking.
- Displays live progress across four simple tabs: **Submit Batch**, **Workers**, **Tasks**, and **Logs** (showing total workers and which worker completed which tasks).
- Includes a benchmarking script (`benchmark.py`) to compare execution time, speedup, and efficiency across 1, 2, and 4 workers.

---

## 3. Project Files & What Each File Does

| File | Role | What It Contains |
| :--- | :--- | :--- |
| **`master.py`** | Coordinator & Dashboard | Runs the Flask web server, initializes SQLite (`workers` and `tasks` tables), serves the 4-tab web UI, spawns/stops worker processes, validates submissions, hands out tasks safely, records results, and builds summary logs. |
| **`worker.py`** | Execution Agent | A standalone Python process that registers with the master, sends a background heartbeat every 3 seconds, repeatedly pulls a pending task over HTTP/JSON, runs the calculation, times it, and posts the result or error back. |
| **`tasks.py`** | Workloads & Validation | Holds the three CPU-bound math functions (`count_primes`, `fibonacci`, `range_sum`) and the `execute_task()` entry point that validates input types and bounds. |
| **`benchmark.py`** | Performance Testing | Automatically runs comparable task batches using 1, 2, and 4 workers (multiple trials each) and computes average batch time, speedup, and parallel efficiency. |

---

## 4. Runtime Example (6 Tasks, 3 Workers)

1. **Queueing the work:** You add 6 tasks in the **Submit Batch** tab. The master saves them in SQLite as `pending`. Nothing runs yet because `EXECUTION_ENABLED` is `False`.
2. **Staging the workers:** In the **Workers** tab, you click **+ Add 1 Worker** three times. `worker-1`, `worker-2`, and `worker-3` appear with status `staged`.
3. **Starting together:** Clicking **Start Execution** sets `EXECUTION_ENABLED = True` and uses `subprocess.Popen` to launch three separate `worker.py` processes at the same time.
4. **Registration & heartbeats:** Each worker registers with `POST /api/workers/register` and starts a quiet background daemon thread to ping `/api/workers/heartbeat` every 3 seconds.
5. **Safe claiming:** All three workers request `POST /api/tasks/claim` almost at the same moment. `CLAIM_LOCK` + SQLite `BEGIN IMMEDIATE` hand task `#1` to `worker-1`, `#2` to `worker-2`, and `#3` to `worker-3` so no task is duplicated.
6. **Parallel execution:** Each worker process runs `execute_task()` from `tasks.py` independently and measures `duration_ms`.
7. **Feedback & pull loop:** Whichever worker finishes first posts its result (or error) to `/api/tasks/<id>/result`, turns `idle`, and immediately claims task `#4`. This continues until all 6 tasks are `completed`, and the **Logs** tab shows how many tasks each worker got and how long it took.

---

## 5. PDC Concepts Implemented (With Code References)

| Concept | Plain-English Meaning | Where It Is in the Code |
| :--- | :--- | :--- |
| **Master–Worker Architecture** | One boss coordinates the queue; helper programs do the work. | `master.py` (Flask API + DB) and `worker.py` (HTTP/JSON agents using `requests.post`). |
| **Process-Level Parallelism** | Separate OS Python processes running side by side (avoiding the GIL between workers). | `master.py` → `start_execution()` using `subprocess.Popen([sys.executable, WORKER_SCRIPT, ...])`. |
| **Synchronization & Mutual Exclusion** | A lock so two workers never grab the exact same pending task. | `master.py` → `claim_task()` using `CLAIM_LOCK = threading.Lock()` + SQLite `BEGIN IMMEDIATE`. |
| **Dynamic Task Scheduling** | Free workers pull the next pending job instead of receiving fixed slices upfront. | `master.py` → `claim_task()` selecting `WHERE status = 'pending' ORDER BY id ASC LIMIT 1`. |
| **Threaded I/O & Events** | Lightweight background threads handle network waiting and alive pings. | `master.py` → `app.run(..., threaded=True)`; `worker.py` → `threading.Thread(target=heartbeat_loop, daemon=True)` signaled by `threading.Event`. |
| **Fault Reporting & Persistence** | Saving progress, timestamps, durations, and errors safely in a database. | `master.py` → `init_db()`, `report_result()`; `worker.py` → `try/except` around `execute_task()`. |
| **Performance Evaluation** | Measuring how much faster extra workers make the batch. | `benchmark.py` → computes speedup $S(p)=T(1)/T(p)$ and efficiency $E(p)=S(p)/p$. |

---

## 6. How to Run the Project

### Prerequisites
- Python 3.9+
- `flask` and `requests` installed:
  ```bash
  uv add flask requests
  ```

### Step 1: Start the Master Server
From the project folder, run:
```bash
uv run master.py
```
The server will start on `http://127.0.0.1:5000` and automatically create `scheduler.db`.

### Step 2: Use the Web Dashboard
1. Open your browser to `http://127.0.0.1:5000`.
2. In **Submit Batch**, click **Add 6 Normal Tasks (2 Prime, 2 Fib, 2 Sum)** (or submit a custom batch).
3. Switch to **Workers** and click **+ Add 1 Worker** as many times as you want (e.g., 3 workers).
4. Click **Start Execution (Run All Workers)**.
5. Watch progress in **Tasks** and view the per-worker breakdown in **Logs**.
6. Use **Stop Workers**, **Delete Offline Workers**, or **Reset All (Clean Slate)** whenever you want to run a fresh demo.

### Step 3: Run the Benchmark (Optional)
With `master.py` running in one terminal, open a second terminal and run:
```bash
uv run benchmark.py
```
This will print average completion times, speedup, and efficiency for 1, 2, and 4 workers.
