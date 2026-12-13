"""Run the mixed AIOS workload under A/B/C/D, then test checkpoint recovery."""

import argparse
import csv
import hashlib
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import yaml

from projects.paper_analysis.benchmarks.benchmark_rate_limit import PAPER, request_json
from projects.paper_analysis.benchmarks.run_rate_limit_suite import ROOT, WORKLOADS, service, settings


GROUPS = {
    "A": (False, "fifo", False),
    "B": (True, "fifo", False),
    "C": (True, "mlfq", False),
    "D": (True, "mlfq", True),
}


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class Integration:
    """Configuration and evidence expected from the merged runtime."""

    def __init__(self, contract, redis_url):
        self.contract = contract
        self.redis_url = redis_url
        self.redis = None

    @staticmethod
    def put(config, path, value):
        *parents, key = path.split(".")
        for parent in parents:
            config = config.setdefault(parent, {})
        config[key] = value

    def config(self, group, workload, mock):
        limit, scheduler, checkpoint = GROUPS[group]
        config = settings(workload, "B" if limit else "A", mock)
        for name, value in (
            ("scheduler", self.contract["scheduler_values"][scheduler]),
            ("checkpoint_enabled", checkpoint),
            ("redis_url", self.redis_url),
        ):
            self.put(config, self.contract["config"][name], value)
        return config

    def observe(self, site, group, path):
        if group in "AB" and not self.contract["features_endpoint"]:
            return
        if not self.contract["features_endpoint"]:
            raise RuntimeError("C/D require a runtime endpoint reporting active experimental features")
        observed = request_json(site + self.contract["features_endpoint"])
        limit, scheduler, checkpoint = GROUPS[group]
        expected = {"rate_limit": limit, "scheduler": scheduler, "checkpoint": checkpoint}
        for name, value in expected.items():
            if observed.get(name) != value or type(observed[name]) is not type(value):
                save(path.with_name(path.stem + "-mismatch.json"), observed)
                raise RuntimeError(f"Group {group}: expected {name}={value!r}, observed {observed.get(name)!r}")
        save(path, observed)

    def checkpoint(self, task_id):
        if self.redis is None:
            import redis

            self.redis = redis.Redis.from_url(self.redis_url, socket_timeout=3, decode_responses=True)
        key = self.contract["redis_key"].format(task_id=task_id)
        records = [json.loads(raw) for raw in self.redis.lrange(key, 0, -1)]
        if not records:
            return None
        records.sort(key=lambda record: record["step_idx"])
        return {self.contract["completed_step_field"]: records[-1]["step_idx"],
                "steps": records}

    def completed_step(self, record):
        return record[self.contract["completed_step_field"]]

    def resume(self, site, task_id):
        endpoint = self.contract.get("resume_endpoint")
        if endpoint:
            return request_json(site + endpoint.format(task_id=task_id), {})
        return None


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def until(condition, deadline, description):
    while time.monotonic() < deadline:
        value = condition()
        if value is not None:
            return value
        time.sleep(0.1)
    raise TimeoutError(description)


def matching_events(stats, run_id):
    return [event for event in stats["events"] if event["run_id"] == run_id]


def require_crash_trace(before):
    require(before, "No model requests were observed before stopping")
    require([event["step"] for event in before if event["status"] == 200] == list(range(1, 7)),
            "Expected exactly steps 1–5 and the held step 6 before stopping")
    require(before[-1]["held"] and "finished_at" not in before[-1],
            "Step 6 was not held at the crash boundary")


def require_resume_trace(before, after):
    require_crash_trace(before)
    require(after and after[0]["step"] == 6, "First model attempt after restart must be step 6")
    require(all(event["step"] in (6, 7, 8) for event in after),
            "An unrecognized or already committed step was requested after restart")
    require([event["step"] for event in after if event["status"] == 200] == [6, 7, 8],
            "Expected one successful completion each for steps 6, 7 and 8")


def run_recovery(checkout, out, integration, site, mock, site_command):
    run_id = uuid.uuid4().hex
    deadline = time.monotonic() + 180
    task_id = None
    evidence = {"run_id": run_id, "group": "D", "passed": False}
    try:
        with service(site_command, checkout, out / "site-before.log", site + "/status",
                     site + "/core/cleanup", new_session=True) as process:
            integration.observe(site, "D", out / "features-before.json")
            task = request_json(site + "/api/tasks", {
                "mode": "deep", "paper_text": PAPER,
                "question": f"Summarize the evidence. [benchmark:{run_id}:deep:1]",
            })
            task_id = task["id"]
            evidence["task_id"] = task_id
            save(out / "submitted.json", task)

            def crash_boundary():
                record = integration.checkpoint(task_id)
                stats = request_json(mock + "/stats")
                attempts = matching_events(stats, run_id)
                if record is None or not attempts:
                    return None
                step = integration.completed_step(record)
                require(type(step) is int and step <= 5,
                        f"Invalid checkpoint or missed crash boundary: completed step {step!r}")
                if step == 5 and attempts[-1]["held"] and "finished_at" not in attempts[-1]:
                    return record, attempts
                return None

            record, before = until(crash_boundary, deadline, "Step 5 commit and held step 6 not observed")
            save(out / "checkpoint-before.json", record)
            save(out / "requests-before.json", before)
            require_crash_trace(before)
            evidence["checkpoint_before"] = 5
            evidence["terminated_pid"] = process.pid
            stopped_at = time.monotonic()
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)
        request_json(mock + "/release-step-six", {})

        with service(site_command, checkout, out / "site-after.log", site + "/status",
                     site + "/core/cleanup"):
            integration.observe(site, "D", out / "features-after.json")
            response = integration.resume(site, task_id)
            if response is not None:
                save(out / "resume.json", response)

            def terminal():
                task = request_json(f"{site}/api/tasks/{task_id}")
                return task if task["status"] in {"completed", "failed", "cancelled"} else None

            task = until(terminal, time.monotonic() + 180, "Resumed task did not reach a terminal state")
            save(out / "terminal.json", task)
            attempts = matching_events(request_json(mock + "/stats"), run_id)
            after = [event for event in attempts if event["attempt"] > before[-1]["attempt"]]
            save(out / "requests-after.json", after)
            require_resume_trace(before, after)
            require(task["id"] == task_id and task["status"] == "completed",
                    "Original task did not complete after restart")
            report = task.get("result", "").splitlines()
            sections = sum(line.startswith("## ") for line in report)
            require(sections == 8, "Resumed task must retain all eight report sections")
            expected_answers = [
                f"Mock paper response {event['attempt']}."
                for event in before[:-1] + after if event["status"] == 200
            ]
            require([line for line in report if line.startswith("Mock paper response ")] == expected_answers,
                    "Report did not retain the five committed results in order")
            seconds = round(after[0]["arrival_monotonic"] - stopped_at, 3)
            evidence.update(sections=sections, first_step_after_restart=after[0]["step"],
                            seconds_to_resume=seconds)
            require(seconds <= 30, f"Recovery exceeded 30 seconds: {seconds}")
            evidence["passed"] = True
    except Exception as error:
        evidence["error"] = str(error)
        raise
    finally:
        save(out / "recovery.json", evidence)


def run_case(out, group, integration, port, *, recovery=False, quick_delay=0):
    workload = WORKLOADS["mixed"]
    site, mock = (f"http://127.0.0.1:{port + offset}" for offset in (0, 1))
    out.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="aios-joint-") as scratch:
        checkout = Path(scratch) / "AIOS"
        shutil.copytree(ROOT, checkout, ignore=shutil.ignore_patterns(
            ".git", ".env", ".venv", "venv", "__pycache__", "proc", "results",
            "config.yaml", "root", "node_modules",
        ))
        if recovery or integration.contract["features_endpoint"]:
            config = integration.config(group, workload, mock)
        else:
            config = settings(workload, group, mock)
        config_text = yaml.safe_dump(config, sort_keys=False)
        (checkout / "aios/config/config.yaml").write_text(config_text, encoding="utf-8")
        # Keep Redis credentials out of the experiment output.
        if integration.redis_url:
            config_text = config_text.replace(integration.redis_url, "<redis-url>")
        (out / "config.yaml").write_text(config_text, encoding="utf-8")
        mock_command = [
            sys.executable, "-m", "projects.paper_analysis.benchmarks.mock_model_api", "--port", str(port + 1),
            "--rpm", str(workload.rpm), "--tpm", str(workload.tpm),
            "--concurrency", str(workload.concurrency), "--latency", str(workload.latency),
        ]
        site_command = [sys.executable, "-m", "uvicorn", "runtime.launch:app",
                        "--host", "127.0.0.1", "--port", str(port)]
        if recovery:
            mock_command.append("--hold-step-six")
        with service(mock_command, checkout, out / "model.log", mock + "/stats"):
            try:
                if recovery:
                    run_recovery(checkout, out, integration, site, mock, site_command)
                    return None
                with service(site_command, checkout, out / "site.log", site + "/status", site + "/core/cleanup"):
                    integration.observe(site, group, out / "features.json")
                    with (out / "client.log").open("w", encoding="utf-8") as log:
                        subprocess.run([
                            sys.executable, "-m", "projects.paper_analysis.benchmarks.benchmark_rate_limit", "--group", group,
                            "--site", site, "--mock", mock, "--quick", str(workload.quick),
                            "--deep", str(workload.deep), "--output", str(out / "raw.json"),
                            "--quick-delay", str(quick_delay),
                        ], cwd=checkout, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=210)
                    integration.observe(site, group, out / "features-after.json")
            finally:
                save(out / "mock-stats.json", request_json(mock + "/stats"))
    return json.loads((out / "raw.json").read_text(encoding="utf-8"))


def summarize(output, runs, errors, recovery):
    rows = []
    for group in GROUPS:
        group_runs = [run for run in runs if run["group"] == group]
        if not group_runs:
            continue
        summaries = [run["summary"] for run in group_runs]
        total = {key: sum(s[key] for s in summaries)
                 for key in ("tasks", "tasks_completed", "api_attempts", "http_429")}
        total_seconds = sum(s["wall_seconds"] for s in summaries)
        row = {
            "group": group, "runs": len(group_runs), **total,
            "success_rate": total["tasks_completed"] / total["tasks"],
            "http_429_rate": total["http_429"] / total["api_attempts"],
            "peak_concurrency": max(s["peak_concurrency"] for s in summaries),
            "mean_wall_seconds": round(total_seconds / len(group_runs), 3),
            "completed_tasks_per_second": round(total["tasks_completed"] / total_seconds, 4),
        }
        for mode in ("quick", "deep"):
            values = sorted(t["elapsed_seconds"] for run in group_runs for t in run["tasks"]
                            if t["mode"] == mode and t["status"] == "completed")
            row[f"{mode}_completed"] = len(values)
            row[f"{mode}_mean_seconds"] = round(statistics.mean(values), 3) if values else None
            rank = (95 * len(values) + 99) // 100
            row[f"{mode}_p95_seconds"] = values[rank - 1] if values else None
        rows.append(row)
    save(output / "summary.json", {"groups": rows, "errors": errors, "recovery": recovery})
    if rows:
        with (output / "summary.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=18400)
    parser.add_argument("--contract", type=Path, default=ROOT / "projects/paper_analysis/benchmarks/joint_contract.example.yaml")
    parser.add_argument("--baseline-only", action="store_true", help="Run A/B without merged features")
    args = parser.parse_args()
    if args.rounds < 1 or not 1024 <= args.base_port < 65535:
        parser.error("Use positive rounds and a port pair in range")
    contract = yaml.safe_load(args.contract.read_text(encoding="utf-8"))
    redis_url = os.environ.get("AIOS_BENCHMARK_REDIS_URL")
    if args.baseline_only:
        contract["features_endpoint"] = None
        redis_url = None
    else:
        if os.name != "posix":
            parser.error("Crash/restart experiment requires POSIX process groups")
        if not contract.get("features_endpoint") or not redis_url:
            parser.error("C/D require a verified feature endpoint and AIOS_BENCHMARK_REDIS_URL")
        import redis

        redis.Redis.from_url(redis_url, socket_timeout=3).ping()
    integration = Integration(contract, redis_url)
    output = args.output.resolve()
    output.mkdir(parents=True)
    source_files = [
        path for folder in ("aios", "runtime", "projects/paper_analysis")
        for path in sorted((ROOT / folder).rglob("*.py"))
    ]
    save(output / "manifest.json", {
        "rounds": args.rounds, "baseline_only": args.baseline_only,
        "workload": vars(WORKLOADS["mixed"]), "contract": contract,
        "python": sys.version,
        "source_sha256": {
            str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in source_files
        },
    })
    runs, errors, recovery = [], [], None
    try:
        groups = ("A", "B") if args.baseline_only else tuple(GROUPS)
        # Verify the D startup contract before spending time running all four groups.
        if not args.baseline_only:
            out = output / "recovery"
            try:
                run_case(out, "D", integration, args.base_port, recovery=True)
            except Exception as error:
                if not (out / "features-before.json").exists():
                    raise
                errors.append({"phase": "recovery", "error": str(error), "type": type(error).__name__})
                print(f"Recovery did not pass: {error}", file=sys.stderr, flush=True)
            finally:
                path = out / "recovery.json"
                if path.exists():
                    recovery = json.loads(path.read_text(encoding="utf-8"))
        for i in range(args.rounds):
            order = groups[i % len(groups):] + groups[:i % len(groups)]
            for group in order:
                out = output / f"round-{i + 1:02d}-{group}"
                runs.append(run_case(out, group, integration, args.base_port))
                print(f"Finished {out.name}", flush=True)
    except Exception as error:
        errors.append({"error": str(error), "type": type(error).__name__})
        raise
    finally:
        summarize(output, runs, errors, recovery)
    if errors:
        sys.exit(1)


if __name__ == "__main__":
    main()
