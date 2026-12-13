"""Run repeatable A/B experiments against the AIOS website and the local model mock."""

import argparse
import csv
import hashlib
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from urllib.request import Request, urlopen

import yaml

from projects.paper_analysis.benchmarks.benchmark_rate_limit import request_json


ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Workload:
    quick: int
    deep: int = 0
    rpm: int = 120
    tpm: int = 300000
    concurrency: int = 16
    latency: float = 0.2
    injected: int = 0


WORKLOADS = {
    "rpm": Workload(4, rpm=3),
    "tpm": Workload(4, tpm=4000),
    "concurrency": Workload(8, concurrency=2, latency=1.5),
    "retry": Workload(1, injected=3),
    "mixed": Workload(10, deep=2, rpm=20, concurrency=4, latency=2),
}


def wait_ready(url, child):
    for _ in range(180):
        if child.poll() is not None:
            raise RuntimeError(f"Service exited while starting {url}")
        try:
            if request_json(url).get("status", "ok") == "ok":
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Service did not become ready: {url}")


@contextmanager
def service(command, cwd, log_path, ready_url, cleanup_url=None, *, new_session=False):
    env = {**os.environ, "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1",
           "PYTHONUNBUFFERED": "1"}
    with log_path.open("w", encoding="utf-8") as log:
        child = subprocess.Popen(
            command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT,
            start_new_session=new_session,
        )
        try:
            wait_ready(ready_url, child)
            yield child
        finally:
            if cleanup_url and child.poll() is None:
                try:
                    with urlopen(Request(cleanup_url, method="POST"), timeout=5):
                        pass
                except OSError:
                    pass
            if child.poll() is None:
                child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def settings(w, group, mock_url):
    return {
        "llms": {
            "models": [{"name": "mock-paper", "backend": "vllm",
                        "hostname": f"{mock_url}/v1", "quota_group": "mock"}],
            "router": {"strategy": "sequential"},
            "use_context_manager": False,
            "rate_limit": {
                "enabled": group == "B",
                "max_batch_workers": 16,
                "wait_timeout_seconds": 150,
                "request_timeout_seconds": 30,
                "retry": {"max_retries": 3},
                "groups": {"mock": {
                    "rpm": w.rpm, "tpm": w.tpm,
                    "request_burst": min(w.rpm, w.concurrency),
                    "token_burst": w.tpm, "max_concurrency": w.concurrency,
                    "rolling_window": True,
                }},
            },
        },
        "storage": {"root_dir": "root", "use_vector_db": False},
        "memory": {"provider": "in-house", "auto_extract": False, "auto_inject": False},
        "scheduler": {"log_mode": "console"},
        "agent_factory": {"log_mode": "console", "max_workers": 64},
    }


def window_peaks(events):
    window = deque()
    count_peak = budget_peak = budget = 0
    for event in events:
        if event["status"] != 200:
            continue
        now = event["arrival_monotonic"]
        while window and window[0][0] <= now - 60:
            budget -= window.popleft()[1]
        window.append((now, event["token_budget"]))
        budget += event["token_budget"]
        count_peak = max(count_peak, len(window))
        budget_peak = max(budget_peak, budget)
    return count_peak, budget_peak


def run_round(checkout, output, scenario, w, repeat, group, port):
    out = output / scenario / f"round-{repeat:02d}-{group}"
    out.mkdir(parents=True)
    site = f"http://127.0.0.1:{port}"
    mock = f"http://127.0.0.1:{port + 1}"
    config = yaml.safe_dump(settings(w, group, mock), sort_keys=False)
    (out / "config.yaml").write_text(config, encoding="utf-8")
    (checkout / "aios/config/config.yaml").write_text(config, encoding="utf-8")
    mock_command = [
        sys.executable, "-m", "projects.paper_analysis.benchmarks.mock_model_api", "--port", str(port + 1),
        "--rpm", str(w.rpm), "--tpm", str(w.tpm), "--concurrency", str(w.concurrency),
        "--latency", str(w.latency), "--inject-429", str(w.injected),
    ]
    site_command = [
        sys.executable, "-m", "uvicorn", "runtime.launch:app",
        "--host", "127.0.0.1", "--port", str(port),
    ]
    client_command = [
        sys.executable, "-m", "projects.paper_analysis.benchmarks.benchmark_rate_limit", "--group", group,
        "--site", site, "--mock", mock, "--quick", str(w.quick), "--deep", str(w.deep),
        "--poll-interval", "0.25", "--output", str(out / "raw.json"),
    ]
    with service(mock_command, checkout, out / "model.log", mock + "/stats"):
        with service(site_command, checkout, out / "site.log", site + "/status", site + "/core/cleanup"):
            with (out / "client.log").open("w", encoding="utf-8") as log:
                subprocess.run(client_command, cwd=checkout, stdout=log, stderr=subprocess.STDOUT,
                               check=True, timeout=210)
    data = json.loads((out / "raw.json").read_text(encoding="utf-8"))
    attempts = data["model_attempts"]
    summary = data["summary"]
    rpm_peak, tpm_peak = window_peaks(attempts)
    retry_gaps = [b["arrival_monotonic"] - a["arrival_monotonic"]
                  for a, b in zip(attempts, attempts[1:])
                  if a["reason"] == "injected" and a["task_index"] == b["task_index"]]
    assert rpm_peak <= w.rpm and tpm_peak <= w.tpm
    assert summary["peak_concurrency"] <= w.concurrency
    if group == "B":
        assert summary["tasks_completed"] == w.quick + w.deep
        assert summary["http_429_by_reason"]["injected"] == w.injected
        assert summary["api_attempts"] == w.quick + 8 * w.deep + summary["http_429"]
        if w.injected:
            assert len(retry_gaps) == w.injected
            assert all(gap >= 1 for gap in retry_gaps)
    elif scenario in {"rpm", "tpm", "concurrency"}:
        assert summary["http_429_by_reason"][scenario] > 0

    print(f"{scenario} {repeat} {group}: {summary['tasks_completed']}/{summary['tasks']} "
          f"completed, {summary['http_429']}/{len(attempts)} HTTP 429", flush=True)
    return {"scenario": scenario, "round": repeat, "group": group, **summary,
            "peak_rolling_rpm": rpm_peak, "peak_rolling_token_budget": tpm_peak,
            "retry_intervals_seconds": retry_gaps}


def run_scenario(output, scenario, w, rounds, port):
    measurements = []
    with tempfile.TemporaryDirectory(prefix="aios-rate-limit-") as scratch:
        checkout = Path(scratch) / "AIOS"
        shutil.copytree(ROOT, checkout, ignore=shutil.ignore_patterns(
            ".git", ".env", ".venv", "venv", "__pycache__", "proc", "results",
            "config.yaml", "root", "node_modules",
        ))
        for repeat in range(1, rounds + 1):
            # Alternate order to reduce bias from warming up and background load.
            for group in ("AB" if repeat % 2 else "BA"):
                measurements.append(run_round(checkout, output, scenario, w, repeat, group, port))
    return measurements


def write_summary(output, rows):
    rows.sort(key=lambda row: (row["scenario"], row["round"], row["group"]))
    fields = ["scenario", "round", "group", "tasks", "tasks_completed", "success_rate",
              "api_attempts", "http_429", "http_429_rate", "peak_concurrency", "peak_rolling_rpm",
              "peak_rolling_token_budget", "wall_seconds", "quick_success_mean_seconds",
              "deep_success_mean_seconds"]
    with (output / "rounds.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({**row, **{f"{mode}_success_mean_seconds": value for mode, value
                                     in row["mean_success_seconds"].items()}})
    totals = []
    for scenario in WORKLOADS:
        for group in "AB":
            subset = [row for row in rows if (row["scenario"], row["group"]) == (scenario, group)]
            if not subset:
                continue
            fields_to_sum = ("tasks", "tasks_completed", "api_attempts", "http_429")
            total = {k: sum(row[k] for row in subset) for k in fields_to_sum}
            totals.append({
                "scenario": scenario, "group": group, "rounds": len(subset), **total,
                "success_rate": total["tasks_completed"] / total["tasks"],
                "http_429_rate": total["http_429"] / total["api_attempts"],
                "max_peak_concurrency": max(row["peak_concurrency"] for row in subset),
                "mean_wall_seconds": round(statistics.mean(row["wall_seconds"] for row in subset), 3),
                "http_429_by_reason": {cause: sum(row["http_429_by_reason"][cause] for row in subset)
                                       for cause in ("rpm", "tpm", "concurrency", "injected")},
            })
    (output / "summary.json").write_text(json.dumps({"totals": totals, "rounds": rows},
                                                   indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--base-port", type=int, default=18300)
    parser.add_argument("--scenario", choices=tuple(WORKLOADS), action="append")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.rounds < 1 or args.jobs < 1 or not 1024 <= args.base_port <= 65526:
        parser.error("Use positive rounds and jobs and a valid base port")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    selected = dict.fromkeys(args.scenario or WORKLOADS)
    paths = ["projects/paper_analysis/benchmarks/mock_model_api.py", "projects/paper_analysis/benchmarks/benchmark_rate_limit.py", "projects/paper_analysis/benchmarks/run_rate_limit_suite.py",
             "runtime/launch.py", "projects/paper_analysis/web_tasks.py", "aios/scheduler/fifo_scheduler.py",
             "aios/scheduler/quota_dispatch.py", "aios/llm_core/adapter.py",
             "aios/llm_core/rate_limiter.py", "aios/llm_core/retry_policy.py"]
    manifest = {
        "python": sys.version, "platform": platform.platform(),
        "versions": {name: version(name) for name in ("aios-agent-sdk", "openai", "litellm", "uvicorn", "fastapi")},
        "source_sha256": {path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in paths},
        "rounds": args.rounds, "jobs": args.jobs, "scenarios": list(selected),
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = [pool.submit(run_scenario, output, s, WORKLOADS[s], args.rounds, args.base_port + i * 2)
                   for i, s in enumerate(selected)]
        rows = [row for future in futures for row in future.result()]
    write_summary(output, rows)


if __name__ == "__main__":
    main()
