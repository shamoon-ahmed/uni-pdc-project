import statistics
import subprocess
import sys
import time
import requests

MASTER = "http://127.0.0.1:5000"
BATCH = [
    *[{"task_type": "prime_count", "payload": 400000} for _ in range(6)],
    *[{"task_type": "fibonacci", "payload": 12000} for _ in range(6)],
    *[{"task_type": "range_sum", "payload": 10000000} for _ in range(6)],
]


def run_trial(num_workers: int) -> float:
    procs = []
    for i in range(num_workers):
        p = subprocess.Popen([sys.executable, "worker.py", "--id", f"worker-{i+1}", "--master", MASTER])
        procs.append(p)

    time.sleep(1.0)
    requests.post(f"{MASTER}/api/tasks/clear", timeout=5)
    requests.post(f"{MASTER}/api/tasks", json={"tasks": BATCH}, timeout=5)

    start = time.perf_counter()
    expected = len(BATCH)
    while True:
        state = requests.get(f"{MASTER}/api/state", timeout=5).json()
        counts = state["counts"]
        done = counts.get("completed", 0) + counts.get("failed", 0)
        if done >= expected:
            break
        time.sleep(0.2)
    elapsed = time.perf_counter() - start

    for p in procs:
        p.terminate()
    for p in procs:
        p.wait(timeout=5)
    return elapsed


def main():
    worker_counts = [1, 2, 4]
    trials = 3
    avgs = {}

    for p in worker_counts:
        times = [run_trial(p) for _ in range(trials)]
        avg = statistics.mean(times)
        avgs[p] = avg
        print(f"p={p} workers -> runs={[round(t, 3) for t in times]}s | avg={avg:.3f}s")

    t1 = avgs[1]
    print("\nWorkers | Avg Time (s) | Speedup S(p) | Efficiency E(p)")
    for p in worker_counts:
        speedup = t1 / avgs[p]
        efficiency = speedup / p
        print(f"{p:7d} | {avgs[p]:12.3f} | {speedup:12.2f} | {efficiency:13.2f}")


if __name__ == "__main__":
    main()