"""Compare FIFO and MLFQ when interactive requests arrive after deep analysis."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import statistics

import yaml

from projects.paper_analysis.benchmarks.run_joint_suite import Integration, ROOT, run_case, save, summarize
from projects.paper_analysis.benchmarks.run_rate_limit_suite import WORKLOADS


QUICK_DELAY = 4.8
GROUPS = ("B", "C")


def case_metrics(run):
    events = run["model_attempts"]
    deep = [event for event in events if event["mode"] == "deep"]
    quick_tasks = [task for task in run["tasks"] if task["mode"] == "quick"]
    first_quick = min(task["submitted_monotonic"] for task in quick_tasks)
    first_arrivals = {}
    for event in events:
        first_arrivals.setdefault((event["mode"], event["task_index"]), event["arrival_monotonic"])
    waits = [first_arrivals["quick", task["index"]] - task["submitted_monotonic"]
             for task in quick_tasks if ("quick", task["index"]) in first_arrivals]
    deep_in_flight = sum(event["arrival_monotonic"] <= first_quick <
                         event["arrival_monotonic"] + event["finished_at"] - event["received_at"]
                         for event in deep if "finished_at" in event)
    prior_steps = sum(event["arrival_monotonic"] < first_quick for event in deep)
    next_after_quick = next((event for event in events if event["arrival_monotonic"] > first_quick), None)
    return {
        "deep_requests_before_quick_submission": prior_steps,
        "deep_in_flight_at_first_quick_submission": deep_in_flight,
        "first_dispatched_after_quick_submission": next_after_quick["mode"] if next_after_quick else None,
        "quick_first_model_arrival_waits_seconds": waits,
        "quick_first_model_arrival_wait_mean_seconds": statistics.mean(waits) if waits else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=18520)
    args = parser.parse_args()
    if args.rounds < 1 or not 1024 <= args.base_port <= 65532:
        parser.error("Use positive rounds and four consecutive ports in range")
    contract = yaml.safe_load((ROOT / "projects/paper_analysis/benchmarks/joint_contract.example.yaml").read_text())
    args.output.mkdir(parents=True, exist_ok=False)
    save(args.output / "manifest.json", {
        "rounds": args.rounds,
        "quick_submission_delay_seconds": QUICK_DELAY,
        "workload": vars(WORKLOADS["mixed"]),
        "groups": GROUPS,
        "source_sha256": {
            str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
            for folder in ("aios", "runtime", "projects/paper_analysis")
            for path in sorted((ROOT / folder).rglob("*.py"))
        },
    })
    runs, errors, measurements = [], [], []
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            for repeat in range(1, args.rounds + 1):
                order = GROUPS if repeat % 2 else GROUPS[::-1]
                cases = []
                for slot, group in enumerate(order):
                    output = args.output / f"round-{repeat:02d}-{group}"
                    future = pool.submit(
                        run_case, output, group, Integration(contract, None),
                        args.base_port + slot * 2, quick_delay=QUICK_DELAY,
                    )
                    cases.append((group, future))
                for group, future in cases:
                    run = future.result()
                    runs.append(run)
                    measurements.append({"round": repeat, "group": group, **case_metrics(run)})
                    print(f"Completed round {repeat} {group}: {run['summary']}", flush=True)
    except Exception as error:
        errors.append(str(error))
        raise
    finally:
        summarize(args.output, runs, errors, None)
        save(args.output / "arrival-metrics.json", measurements)


if __name__ == "__main__":
    main()
