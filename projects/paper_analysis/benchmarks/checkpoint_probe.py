"""Experiment-only ASGI entry point for timing website checkpoint writes."""

import os
from functools import wraps
from pathlib import Path
import time
import json
from threading import Lock

from aios.checkpoint.manager import CheckpointManager


def install_probe(output):
    lock = Lock()

    def instrument(method_name):
        method = getattr(CheckpointManager, method_name)

        @wraps(method)
        def measured(manager, run_id, *args, **kwargs):
            started = time.perf_counter_ns()
            result = method(manager, run_id, *args, **kwargs)
            elapsed = time.perf_counter_ns() - started
            event = {
                "phase": method_name,
                "task_id": run_id,
                "step": (result if method_name == "begin_step" else args[0]).step_idx,
                "elapsed_ns": elapsed,
            }
            if manager.enabled and manager.store.using_redis:
                with lock, output.open("a", encoding="utf-8") as stream:
                    stream.write(json.dumps(event) + "\n")
            return result

        setattr(CheckpointManager, method_name, measured)

    for name in ("begin_step", "commit_step"):
        instrument(name)


install_probe(Path(os.environ["AIOS_CHECKPOINT_PROBE_OUTPUT"]))

from runtime.launch import app  # noqa: E402, F401
