"""Derive quota peaks and dispatch proxies from the preserved HTTP experiments."""

import argparse
import json
from pathlib import Path
import statistics

from projects.paper_analysis.benchmarks.run_rate_limit_suite import window_peaks


def read(path):
    return json.loads(path.read_text())


def quota_rows(directory, experiment):
    rows = []
    for path in sorted(directory.rglob("raw.json")):
        run = read(path)
        if run["group"] not in ("A", "B"):
            continue
        rpm, tpm = window_peaks(run["model_attempts"])
        limits = run["mock_settings"]
        rows.append({
            "experiment": experiment,
            "scenario": path.parent.parent.name if experiment != "joint" else "mixed",
            "round": int(path.parent.name.split("-")[1]),
            "group": run["group"],
            "rolling_rpm_peak": rpm,
            "rpm_limit": limits["rpm"],
            "rpm_peak_utilization": rpm / limits["rpm"],
            "rolling_token_budget_peak": tpm,
            "tpm_limit": limits["tpm"],
            "tpm_peak_utilization": tpm / limits["tpm"],
            "peak_concurrency": run["summary"]["peak_concurrency"],
            "concurrency_limit": limits["max_concurrency"],
        })
    return rows


def schedule_rows(directory):
    rows = []
    for path in sorted(directory.glob("round-*/raw.json")):
        run = read(path)
        events = [event for event in run["model_attempts"] if event["status"] == 200]
        waits, gaps = [], []
        for task in run["tasks"]:
            attempts = sorted((e for e in events if e["mode"] == task["mode"]
                               and e["task_index"] == task["index"]),
                              key=lambda event: event["arrival_monotonic"])
            if task["mode"] == "quick":
                assert len(attempts) == 1
                waits.append(attempts[0]["arrival_monotonic"] - task["submitted_monotonic"])
            else:
                assert [e["step"] for e in attempts] == list(range(1, 9))
                for previous, following in zip(attempts, attempts[1:]):
                    completion = (previous["arrival_monotonic"]
                                  + previous["finished_at"] - previous["received_at"])
                    gaps.append(following["arrival_monotonic"] - completion)
        assert len(waits) == 10 and len(gaps) == 14 and min(waits + gaps) >= 0
        rows.append({"round": int(path.parent.name.split("-")[1]), "group": run["group"],
                     "quick_first_model_arrival_seconds": waits,
                     "deep_completion_to_next_model_arrival_seconds": gaps})
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    quota = []
    for label, folder in (("specialty", "rate-limit-specialty"), ("regression", "rate-limit-regression"),
                          ("joint", "joint-experiment")):
        quota.extend(quota_rows(args.results / f"{folder}-2026-12-12", label))
    schedule = schedule_rows(args.results / "mlfq-overlap-2026-12-12")
    assert len(quota) == 48 and len(schedule) == 6
    summary = {}
    for group in "BC":
        cases = [row for row in schedule if row["group"] == group]
        quick = [x for row in cases for x in row["quick_first_model_arrival_seconds"]]
        deep = [x for row in cases for x in row["deep_completion_to_next_model_arrival_seconds"]]
        summary[group] = {"quick_mean": statistics.mean(quick), "quick_max": max(quick),
                          "deep_gap_mean": statistics.mean(deep), "deep_gap_max": max(deep)}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"quota": quota, "schedule": schedule, "schedule_summary": summary},
                                      indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
