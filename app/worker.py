import argparse
import threading
import time
import requests
from tasks import execute_task


def heartbeat_loop(master_url: str, worker_id: str, stop_event: threading.Event):
    while not stop_event.is_set():
        try:
            requests.post(
                f"{master_url}/api/workers/heartbeat",
                json={"worker_id": worker_id},
                timeout=3,
            )
        except requests.RequestException:
            pass
        stop_event.wait(3)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="Unique worker ID")
    parser.add_argument("--master", default="http://127.0.0.1:5000")
    parser.add_argument("--poll", type=float, default=0.2)
    args = parser.parse_args()

    master_url = args.master.rstrip("/")
    worker_id = args.id

    while True:
        try:
            requests.post(f"{master_url}/api/workers/register", json={"worker_id": worker_id}, timeout=5)
            break
        except requests.RequestException:
            print(f"[{worker_id}] Waiting for master at {master_url}...")
            time.sleep(1)

    stop_hb = threading.Event()
    hb_thread = threading.Thread(target=heartbeat_loop, args=(master_url, worker_id, stop_hb), daemon=True)
    hb_thread.start()

    print(f"[{worker_id}] Registered and polling {master_url}")
    try:
        while True:
            resp = requests.post(f"{master_url}/api/tasks/claim", json={"worker_id": worker_id}, timeout=5)
            resp.raise_for_status()
            task = resp.json().get("task")
            if not task:
                time.sleep(args.poll)
                continue

            task_id = task["id"]
            task_type = task["task_type"]
            payload = task["payload"]
            start = time.perf_counter()

            try:
                result = execute_task(task_type, payload)
                duration_ms = (time.perf_counter() - start) * 1000.0
                requests.post(
                    f"{master_url}/api/tasks/{task_id}/result",
                    json={"worker_id": worker_id, "ok": True, "result": result, "duration_ms": duration_ms},
                    timeout=5,
                )
                print(f"[{worker_id}] Task #{task_id} ({task_type}) done in {duration_ms:.1f} ms")
            except Exception as exc:
                duration_ms = (time.perf_counter() - start) * 1000.0
                requests.post(
                    f"{master_url}/api/tasks/{task_id}/result",
                    json={"worker_id": worker_id, "ok": False, "error": str(exc), "duration_ms": duration_ms},
                    timeout=5,
                )
                print(f"[{worker_id}] Task #{task_id} failed: {exc}")
    except KeyboardInterrupt:
        print(f"\n[{worker_id}] Shutting down.")
    finally:
        stop_hb.set()


if __name__ == "__main__":
    main()