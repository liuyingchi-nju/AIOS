"""Compare checkpoint overhead under a fixed, evenly spaced website workload."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
import uuid

import redis
import yaml

from projects.paper_analysis.benchmarks.benchmark_rate_limit import request_json, run_task
from projects.paper_analysis.benchmarks.run_joint_suite import Integration, save
from projects.paper_analysis.benchmarks.run_rate_limit_suite import ROOT, WORKLOADS, service

PACKAGE = "projects.paper_analysis.benchmarks"
BENCHMARK_DIR = Path(__file__).resolve().parent
INTERVAL = 6
MODES = ("deep", *("quick",) * 5, "deep", *("quick",) * 5)
TRAFFIC_FIELDS = ("total_net_input_bytes", "total_net_output_bytes")


@contextmanager
def redis_instance(binary, port, directory, log_path):
    with log_path.open("w", encoding="utf-8") as log:
        child = subprocess.Popen([
            binary, "--bind", "127.0.0.1", "--port", str(port), "--dir", str(directory),
            "--save", "", "--appendonly", "yes", "--appendfsync", "everysec",
        ], stdout=log, stderr=subprocess.STDOUT)
        try:
            yield child
        finally:
            child.terminate()
            try:
                child.wait(5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def network(client):
    stats = client.info("stats")
    return {key: stats[key] for key in TRAFFIC_FIELDS}


def scheduled_tasks(site):
    run_id = uuid.uuid4().hex
    started = time.monotonic()
    counts = Counter()

    def submit(mode, index, offset):
        time.sleep(max(0, started + offset - time.monotonic()))
        record = run_task(site, run_id, mode, index, 160, 0.25)
        record["planned_offset_seconds"] = offset
        record["observed_offset_seconds"] = record["submitted_monotonic"] - started
        record["terminal_observed_seconds"] = record["observed_offset_seconds"] + record["elapsed_seconds"]
        return record

    with ThreadPoolExecutor(max_workers=len(MODES)) as pool:
        futures = []
        for slot, mode in enumerate(MODES):
            counts[mode] += 1
            futures.append(pool.submit(submit, mode, counts[mode], slot * INTERVAL))
        tasks = [future.result() for future in futures]
    return run_id, tasks


def distribution(values):
    if not values:
        return None
    ordered = sorted(values)
    return {"count": len(values), "mean_ms": statistics.mean(values),
            "p95_ms": ordered[math.ceil(.95 * len(values)) - 1]}


def run_case(output, group, port, redis_bin, contract):
    output.mkdir()
    site = f"http://127.0.0.1:{port}"
    mock = f"http://127.0.0.1:{port + 1}"
    redis_url = f"redis://127.0.0.1:{port + 2}/0"
    workload = WORKLOADS["mixed"]
    integration = Integration(contract, redis_url)
    config = integration.config(group, workload, mock)
    config_text = yaml.safe_dump(config, sort_keys=False)
    save(output / "setup.json", {"group": group, "config": config, "interval_seconds": INTERVAL})
    with tempfile.TemporaryDirectory(prefix="aios-overhead-") as temp:
        # Use the actual runtime packages with isolated configuration and task storage.
        temp = Path(temp)
        import shutil
        for folder in ("aios", "runtime", "projects"):
            shutil.copytree(ROOT / folder, temp / folder, ignore=shutil.ignore_patterns(
                "__pycache__", "results", "config.yaml",
            ))
        (temp / "aios/config/config.yaml").write_text(config_text, encoding="utf-8")
        mock_command = [sys.executable, "-m", f"{PACKAGE}.mock_model_api",
                        "--port", str(port + 1), "--rpm", str(workload.rpm),
                        "--tpm", str(workload.tpm), "--concurrency", str(workload.concurrency),
                        "--latency", str(workload.latency)]
        site_command = [sys.executable, "-m", "uvicorn", f"{PACKAGE}.checkpoint_probe:app",
                        "--host", "127.0.0.1", "--port", str(port)]
        timings = output / "checkpoint-writes.jsonl"
        os.environ["AIOS_CHECKPOINT_PROBE_OUTPUT"] = str(timings)
        redis_dir = temp / "redis"
        redis_dir.mkdir()
        with redis_instance(redis_bin, port + 2, redis_dir, output / "redis.log") as process:
            with redis.Redis.from_url(redis_url, socket_timeout=2) as client:
                for _ in range(50):
                    try:
                        client.ping()
                        break
                    except redis.ConnectionError:
                        if process.poll() is not None:
                            raise RuntimeError("Redis process exited")
                        time.sleep(.1)
                else:
                    raise RuntimeError("Redis did not start")
                with service(mock_command, temp, output / "model.log", mock + "/stats"):
                    with service(site_command, temp, output / "site.log", site + "/status", site + "/core/cleanup"):
                        integration.observe(site, group, output / "features.json")
                        idle = network(client)
                        before = network(client)
                        run_id, tasks = scheduled_tasks(site)
                        after = network(client)
                        model = request_json(mock + "/stats")
    events = [event for event in model["events"] if event["run_id"] == run_id]
    writes = [json.loads(line) for line in timings.read_text().splitlines()] if timings.exists() else []
    raw = {key: after[key] - before[key] for key in TRAFFIC_FIELDS}
    background = {key: before[key] - idle[key] for key in TRAFFIC_FIELDS}
    adjusted = {key: raw[key] - background[key] for key in TRAFFIC_FIELDS}
    save(output / "raw.json", {"tasks": tasks, "model_attempts": events, "checkpoint_writes": writes,
                              "redis_network": {"idle": idle, "before": before, "after": after,
                                                "raw_delta": raw, "sampling_overhead": background,
                                                "adjusted_delta": adjusted}})
    completed = sum(t["status"] == "completed" for t in tasks)
    duration = max(t["terminal_observed_seconds"] for t in tasks)
    actual_steps = {(t["task_id"], step, phase) for t in tasks if t["mode"] == "deep"
                    for step in range(1, 9) for phase in ("begin_step", "commit_step")}
    observed_steps = Counter((w["task_id"], w["step"], w["phase"]) for w in writes)
    assert completed == len(MODES) and len(events) == 26 and all(e["status"] == 200 for e in events)
    assert max(t["observed_offset_seconds"] - t["planned_offset_seconds"] for t in tasks) < .5
    assert all(t["sections"] == 8 for t in tasks if t["mode"] == "deep")
    assert observed_steps == (Counter(actual_steps) if group == "D" else Counter())
    pairs = {}
    for w in writes:
        key = w["task_id"], w["step"]
        pairs[key] = pairs.get(key, 0) + w["elapsed_ns"] / 1_000_000
    return {
        "group": group, "tasks_completed": completed, "duration_seconds": duration,
        "throughput": completed / duration, "http_429": 0,
        "redis_payload_bytes": adjusted,
        "write_ms": {phase: distribution([w["elapsed_ns"] / 1_000_000 for w in writes if w["phase"] == phase])
                     for phase in ("begin_step", "commit_step")},
        "write_total_ms": distribution(list(pairs.values())),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=18550)
    args = parser.parse_args()
    if args.rounds < 1 or not 1024 <= args.base_port <= 65533:
        parser.error("Use positive rounds and three consecutive ports in range")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    contract = yaml.safe_load((BENCHMARK_DIR / "joint_contract.example.yaml").read_text())
    source_files = [p for folder in ("aios", "runtime", "projects/paper_analysis")
                    for p in sorted((ROOT / folder).rglob("*.py"))]
    save(output / "manifest.json", {
        "rounds": args.rounds, "interval_seconds": INTERVAL, "submission_modes": MODES,
        "workload": vars(WORKLOADS["mixed"]), "python": sys.version,
        "redis_version": subprocess.check_output([args.redis_server, "--version"], text=True).strip(),
        "source_sha256": {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                          for p in source_files},
    })
    runs = []
    try:
        for repeat in range(1, args.rounds + 1):
            for group in ("CD" if repeat % 2 else "DC"):
                result = run_case(output / f"round-{repeat:02d}-{group}", group,
                                  args.base_port, args.redis_server, contract)
                runs.append({"round": repeat, **result})
                print(f"Round {repeat} {group}: {result}", flush=True)
    finally:
        save(output / "summary.json", runs)


if __name__ == "__main__":
    main()
