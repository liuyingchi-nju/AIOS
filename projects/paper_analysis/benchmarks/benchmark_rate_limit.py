"""Submit paper tasks over HTTP and save experiment measurements as JSON."""

import argparse
import json
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

PAPER = (
    "This study compares FIFO and round-robin scheduling using synthetic workloads. "
    "It varies request duration and arrival rate, and measures waiting time and throughput. "
    "The authors limit their conclusions to the workloads evaluated."
)


def request_json(url, form=None):
    data = urlencode(form).encode() if form is not None else None
    with urlopen(Request(url, data=data), timeout=10) as response:
        return json.load(response)


def run_task(base_url, run_id, mode, index, timeout, poll_interval):
    started = time.monotonic()
    record = {"mode": mode, "index": index, "submitted_monotonic": started}
    try:
        task = request_json(f"{base_url}/api/tasks", {
            "mode": mode,
            "paper_text": PAPER,
            "question": f"Summarize the evidence. [benchmark:{run_id}:{mode}:{index}]",
        })
        record["task_id"] = task["id"]
        while task["status"] not in {"completed", "failed", "cancelled"}:
            remaining = started + timeout - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(poll_interval, remaining))
            task = request_json(f"{base_url}/api/tasks/{record['task_id']}")
        terminal = task["status"] in {"completed", "failed", "cancelled"}
        record["status"] = task["status"] if terminal else "poll_timeout"
        record["error"] = task.get("error")
        record["sections"] = sum(
            line.startswith("## ") for line in task.get("result", "").splitlines()
        )
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        record.update(status="http_error", error=str(error))
    record["elapsed_seconds"] = round(time.monotonic() - started, 3)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", choices=("A", "B", "C", "D"), default="A")
    parser.add_argument("--site", default="http://127.0.0.1:18080")
    parser.add_argument("--mock", default="http://127.0.0.1:18081")
    parser.add_argument("--quick", type=int, default=10)
    parser.add_argument("--deep", type=int, default=2)
    parser.add_argument("--quick-delay", type=float, default=0,
                        help="Seconds after deep submission to launch quick tasks")
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    total = args.quick + args.deep
    if min(args.quick, args.deep) < 0 or not 1 <= total <= 50:
        parser.error("Submit between 1 and 50 tasks")
    if not 0 < args.timeout < float("inf") or not 0 < args.poll_interval < float("inf"):
        parser.error("Timeout and polling interval must be finite and positive")

    if not 0 <= args.quick_delay < float("inf"):
        parser.error("Quick delay must be finite and nonnegative")

    site, mock = args.site.rstrip("/"), args.mock.rstrip("/")
    if request_json(f"{site}/status").get("status") != "ok":
        parser.exit(2, "AIOS status is not ready.\n")
    stats = request_json(f"{mock}/stats")
    if stats["events"]:
        parser.exit(2, "Restart the mock before each run so it starts with fresh quotas.\n")

    run_id = uuid.uuid4().hex
    started = time.monotonic()
    jobs = [(mode, i + 1) for mode, count in (("quick", args.quick), ("deep", args.deep))
            for i in range(count)]
    if args.quick_delay:
        jobs.sort(key=lambda job: job[0])

    def submit(mode, index):
        if mode == "quick" and args.quick_delay:
            time.sleep(max(0, started + args.quick_delay - time.monotonic()))
        return run_task(site, run_id, mode, index, args.timeout, args.poll_interval)

    with ThreadPoolExecutor(max_workers=total) as pool:
        futures = [pool.submit(submit, mode, index) for mode, index in jobs]
        tasks = [future.result() for future in futures]
    elapsed = time.monotonic() - started
    stats = request_json(f"{mock}/stats")
    events = [event for event in stats.pop("events") if event["run_id"] == run_id]
    rejected = sum(event["status"] == 429 for event in events)
    for task in tasks:
        matching = [
            event for event in events
            if (event["mode"], event["task_index"]) == (task["mode"], task["index"])
        ]
        task["api_attempts"] = len(matching)
        task["http_429"] = sum(event["status"] == 429 for event in matching)
        task["model_successes"] = sum(
            event["status"] == 200 and "finished_at" in event for event in matching
        )
    completed = [task for task in tasks if task["status"] == "completed"]
    summary = {
        "tasks": total,
        "tasks_completed": len(completed),
        "success_rate": len(completed) / total,
        "completed_by_mode": {mode: sum(t["mode"] == mode for t in completed)
                              for mode in ("quick", "deep")},
        "api_attempts": len(events),
        "http_429": rejected,
        "http_429_rate": rejected / len(events) if events else None,
        "http_429_by_reason": {
            reason: sum(event["reason"] == reason for event in events)
            for reason in ("rpm", "tpm", "concurrency", "injected")
        },
        "peak_concurrency": max((event["active"] for event in events), default=0),
        "wall_seconds": round(elapsed, 3),
        "mean_success_seconds": {
            mode: round(statistics.mean(times), 3) if times else None
            for mode in ("quick", "deep")
            for times in [[task["elapsed_seconds"] for task in completed if task["mode"] == mode]]
        },
    }
    result = {
        "group": args.group,
        "run_id": run_id,
        "input": {"paper_text": PAPER, "quick": args.quick, "deep": args.deep},
        "mock_settings": stats,
        "summary": summary,
        "tasks": tasks,
        "model_attempts": events,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    incomplete = any(
        task["status"] not in {"completed", "failed"}
        or task["api_attempts"] == 0
        or (
            task["status"] == "completed"
            and (
                task["model_successes"] != (8 if task["mode"] == "deep" else 1)
                or (task["mode"] == "deep" and task["sections"] != 8)
            )
        )
        for task in tasks
    )
    if incomplete:
        parser.exit(1, "Incomplete benchmark. Inspect the saved tasks and model attempts.\n")


if __name__ == "__main__":
    main()
