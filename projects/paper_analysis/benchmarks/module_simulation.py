#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
实验 harness：A/B/C/D 四组对照，验证反馈调度与 checkpoint 的效果。

组别定义
--------
  A  原始 AIOS          FIFO 调度 + 直接调用（无限流、无调度、无 checkpoint）
  B  + 配额准入         FIFO + 令牌桶限流（RPM/并发），429 退避
  C  + 反馈调度         MLFQ 调度 + 令牌桶限流
  D  + 完整             MLFQ + 限流 + 步骤级 checkpoint（含第 5 步强杀 + 恢复）

负载
----
  - 快速问答 quick   1-2 次模型调用，目标延迟敏感
  - 深度分析 deep    固定 8 步
  - 批量任务 batch   4 步

指标
----
  - 延迟 p50 / p95（按任务类型分开统计）
  - 吞吐（每秒完成任务数）
  - 429 比例、配额利用率
  - 恢复时间、丢失步骤数、重复副作用次数

用法
----
  python -m projects.paper_analysis.benchmarks.module_simulation            # 跑全部四组并打印表格
  python -m projects.paper_analysis.benchmarks.module_simulation --json out.json
"""

from __future__ import annotations

# ----------------------------------------------------------------------
# 把 AIOS 的重依赖打桩（实验只用到调度与 checkpoint 的纯逻辑）
# ----------------------------------------------------------------------
import sys as _sys
import types as _types


def _install_stubs():
    for _name in (
        "aios.llm_core.adapter",
        "aios.memory.manager",
        "aios.storage.storage",
        "aios.tool.manager",
    ):
        if _name in _sys.modules:
            continue
        _mod = _types.ModuleType(_name)
        for _cls in ("LLMAdapter", "MemoryManager", "StorageManager", "ToolManager"):
            setattr(_mod, _cls, type(_cls, (), {}))
        _sys.modules[_name] = _mod


_install_stubs()


import argparse
import json
import random
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

# ----------------------------------------------------------------------
# 负载定义
# ----------------------------------------------------------------------


@dataclass
class Task:
    task_id: int
    kind: str            # quick / deep / batch
    steps: int
    agent_name: str
    arrived_at: float = 0.0
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    completed_steps: int = 0
    side_effects: int = 0

    @property
    def latency(self) -> Optional[float]:
        if self.finished_at is None:
            return None
        return self.finished_at - self.arrived_at


def build_workload(seed: int = 42, n_quick: int = 30, n_deep: int = 2, n_batch: int = 6) -> List[Task]:
    """构造混合突发负载：全部在 t=0 附近到达（模拟集中提交）。"""
    rng = random.Random(seed)
    tasks: List[Task] = []
    tid = 0
    plan = (
        [("quick", 2, "quick_qa")] * n_quick
        + [("deep", 8, "deep_research_agent")] * n_deep
        + [("batch", 4, "batch_worker")] * n_batch
    )
    rng.shuffle(plan)
    for kind, steps, agent in plan:
        tid += 1
        tasks.append(Task(
            task_id=tid, kind=kind, steps=steps, agent_name=agent,
            arrived_at=rng.uniform(0, 0.05),
        ))
    tasks.sort(key=lambda t: t.arrived_at)
    return tasks


# ----------------------------------------------------------------------
# 模拟 LLM：固定延迟 + 可选的 429
# ----------------------------------------------------------------------


class SimLLM:
    def __init__(self, latency: float = 0.01, fail_rate: float = 0.0, seed: int = 7):
        self.latency = latency
        self.fail_rate = fail_rate
        self.rng = random.Random(seed)
        self.calls = 0
        self.failures = 0

    def call(self, task: Task) -> bool:
        """返回 True 表示本次调用成功。"""
        self.calls += 1
        time.sleep(self.latency)
        if self.rng.random() < self.fail_rate:
            self.failures += 1
            return False
        return True


# ----------------------------------------------------------------------
# 令牌桶限流（B/C/D 组使用）
# ----------------------------------------------------------------------


class TokenBucket:
    def __init__(self, rpm: int = 600, concurrency: int = 8):
        self.rate = rpm / 60.0          # 每秒令牌
        self.capacity = max(1, rpm // 60)
        self.tokens = float(self.capacity)
        self.last = time.time()
        self.concurrency = concurrency
        self.inflight = 0
        self.rejected = 0
        self.admitted = 0

    def _refill(self):
        now = time.time()
        self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
        self.last = now

    def try_acquire(self) -> bool:
        self._refill()
        if self.inflight >= self.concurrency:
            self.rejected += 1
            return False
        if self.tokens < 1.0:
            self.rejected += 1
            return False
        self.tokens -= 1.0
        self.admitted += 1
        self.inflight += 1
        return True

    def release(self):
        self.inflight = max(0, self.inflight - 1)


# ----------------------------------------------------------------------
# 调度器适配：FIFO / MLFQ
# ----------------------------------------------------------------------


class FIFOQueue:
    name = "FIFO"

    def __init__(self):
        self.q = deque()

    def push(self, task: Task):
        self.q.append(task)

    def pop(self) -> Optional[Task]:
        return self.q.popleft() if self.q else None

    def __len__(self):
        return len(self.q)


class MLFQAdapter:
    """把任务塞进真实的 MLFQScheduler 队列逻辑。"""

    name = "MLFQ"

    def __init__(self):
        from aios.scheduler.mlfq_scheduler import MLFQScheduler, MLFQStats, NUM_QUEUES
        self.sched = MLFQScheduler.__new__(MLFQScheduler)
        self.sched.time_slices = [1, 3, 6]
        self.sched.aging_threshold = 0.05
        self.sched.long_task_share = 0.3
        self.sched.task_classifier = MLFQScheduler._default_classifier
        self.sched.queues = {
            k: [deque() for _ in range(NUM_QUEUES)]
            for k in ("LLM", "Memory", "Storage", "Tool")
        }
        self.sched.stats = MLFQStats()
        from threading import Lock
        self.sched._lock = Lock()
        self.sched._high_streak = 0
        self.sched._low_queue_patience = 1
        import types
        self.sched.logger = types.SimpleNamespace(log=lambda *a, **k: None)

        self._task_by_id: Dict[int, Task] = {}
        self._next_id = 0

    def push(self, task: Task):
        # 借用一个轻量对象让 MLFQ 分类器识别任务类型
        class _Probe:
            pass
        probe = _Probe()
        probe.agent_name = task.agent_name
        probe.query = {}
        rec = self.sched._enqueue("LLM", probe)
        self._task_by_id[rec.task_id] = task

    def pop(self) -> Optional[Task]:
        picked = self.sched._pop_next("LLM")
        if picked is None:
            return None
        rec, _probe = picked
        task = self._task_by_id.get(rec.task_id)
        if task is None:
            return None
        # 记录该任务被降级的情况
        task._mlfq_record = rec
        return task

    def __len__(self):
        return sum(len(q) for q in self.sched.queues["LLM"])


# ----------------------------------------------------------------------
# 单组实验
# ----------------------------------------------------------------------


@dataclass
class GroupConfig:
    name: str
    scheduler: str          # fifo / mlfq
    rate_limit: bool
    checkpoint: bool
    kill_step: int = 0      # >0 表示在第 N 步强杀


def run_group(cfg: GroupConfig, tasks: List[Task], llm_latency: float = 0.008,
              seed: int = 42) -> Dict[str, Any]:
    from aios.checkpoint.manager import CheckpointManager, CheckpointStore

    llm = SimLLM(latency=llm_latency, fail_rate=0.0, seed=seed)
    bucket = TokenBucket(rpm=600, concurrency=8) if cfg.rate_limit else None

    if cfg.scheduler == "mlfq":
        queue = MLFQAdapter()
    else:
        queue = FIFOQueue()

    manager = None
    if cfg.checkpoint:
        store = CheckpointStore(host="127.0.0.1", port=1, prefix="exp")
        manager = CheckpointManager(store=store, enabled=True)

    killed = None
    recovery_start = None
    recovery_time = 0.0
    lost_steps = 0
    duplicate_side_effects = 0
    duplicate_prevented = 0
    committed_effects = {}

    for t in tasks:
        t.started_at = t.finished_at = None
        t.completed_steps = 0
        t.side_effects = 0
        queue.push(t)

    t_begin = time.time()
    for _t in tasks:
        _t.arrived_at = t_begin + _t.arrived_at   # 相对偏移 → 绝对时刻
    while len(queue) > 0:
        task = queue.pop()
        if task is None:
            break

        if bucket is not None:
            # 拿不到配额 → 退避后放回队列（准入控制）
            if not bucket.try_acquire():
                time.sleep(0.001)
                queue.push(task)
                continue

        if task.started_at is None:
            task.started_at = time.time()

        for step in range(task.completed_steps, task.steps):
            if manager is not None:
                run_id = f"task-{task.task_id}"
                if step == 0:
                    manager.start_run(run_id, goal=task.kind, total_steps=task.steps)
                rec = manager.begin_step(run_id, step + 1, "LLM", task.agent_name,
                                         {"task": task.task_id, "step": step})
            ok = llm.call(task)
            if not ok:
                break
            task.completed_steps = step + 1
            # 副作用：deep 任务在第 3 步写一次（早于故障注入点），最后一步再写一次
            side_effect_step = (2 == step) or (step == task.steps - 1)
            if side_effect_step:
                rid = f"task-{task.task_id}"
                fname = (f"out-{task.task_id}.md" if step == 2
                         else f"final-{task.task_id}.md")
                args = {"task": task.task_id, "path": fname}
                if manager is not None:
                    # 把"写文件"做成一条真正的 checkpoint 步骤，commit 时才会登记 seen
                    effect_rec = manager.begin_step(
                        rid, step + 1, "Tool", "write_file", args)
                    if manager.is_duplicate(rid, "write_file", args):
                        duplicate_side_effects += 1
                        manager.commit_step(rid, effect_rec, {"blocked": True})
                    else:
                        task.side_effects += 1
                        committed_effects.setdefault(task.task_id, []).append(args)
                        manager.commit_step(rid, effect_rec, {"ok": True})
                else:
                    task.side_effects += 1

            if manager is not None:
                manager.commit_step(f"task-{task.task_id}", rec, {"step": step})

            # 故障注入：deep 任务第 5 步后强杀
            if cfg.kill_step and task.kind == "deep" and (step + 1) == cfg.kill_step and killed is None:
                killed = task
                recovery_start = time.time()
                manager.stats["recoveries"] += 1
                # 恢复：读回已完成步骤
                result = manager.recover(f"task-{task.task_id}")
                lost_steps = max(0, (step + 1) - result["resume_step"] - 1)
                recovery_time = time.time() - recovery_start
                # 恢复后：重放已提交的副作用调用，验证幂等拦截
                rid = f"task-{task.task_id}"
                for args in committed_effects.get(task.task_id, []):
                    if manager.is_duplicate(rid, "write_file", args):
                        duplicate_prevented += 1
                # 从恢复点继续
                task.completed_steps = result["resume_step"]
                queue.push(task)
                break

        if bucket is not None:
            bucket.release()

        if task.completed_steps >= task.steps:
            task.finished_at = time.time()

    elapsed = time.time() - t_begin

    # ---------------- 指标 ----------------
    def latencies(kind):
        vals = [t.latency for t in tasks if t.kind == kind and t.latency is not None]
        return sorted(vals)

    def pct(vals, p):
        if not vals:
            return None
        k = max(0, min(len(vals) - 1, int(round(p / 100.0 * (len(vals) - 1)))))
        return vals[k]

    quick = latencies("quick")
    deep = latencies("deep")
    finished = [t for t in tasks if t.finished_at is not None]

    return {
        "group": cfg.name,
        "scheduler": cfg.scheduler,
        "rate_limit": cfg.rate_limit,
        "checkpoint": cfg.checkpoint,
        "elapsed": round(elapsed, 3),
        "throughput": round(len(finished) / elapsed, 2) if elapsed > 0 else 0,
        "finished": len(finished),
        "total_tasks": len(tasks),
        "quick_p50": round(pct(quick, 50), 4) if quick else None,
        "quick_p95": round(pct(quick, 95), 4) if quick else None,
        "deep_p50": round(pct(deep, 50), 4) if deep else None,
        "llm_calls": llm.calls,
        "failures": llm.failures,
        "429_rate": round(bucket.rejected / max(1, bucket.rejected + bucket.admitted), 4) if bucket else 0.0,
        "admitted": bucket.admitted if bucket else llm.calls,
        "recovery_time": round(recovery_time, 4),
        "lost_steps": lost_steps,
        "duplicate_side_effects": duplicate_side_effects,
        "duplicate_prevented": duplicate_prevented,
        "checkpoint_stats": manager.snapshot() if manager else None,
        "mlfq_stats": queue.sched.stats.snapshot() if cfg.scheduler == "mlfq" else None,
    }


# ----------------------------------------------------------------------
# 主流程
# ----------------------------------------------------------------------


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()

    configs = [
        GroupConfig("A 原始AIOS", scheduler="fifo", rate_limit=False, checkpoint=False),
        GroupConfig("B +配额准入", scheduler="fifo", rate_limit=True, checkpoint=False),
        GroupConfig("C +反馈调度", scheduler="mlfq", rate_limit=True, checkpoint=False),
        GroupConfig("D +完整", scheduler="mlfq", rate_limit=True, checkpoint=True, kill_step=5),
    ]

    all_results = []
    print("=" * 100)
    print("A/B/C/D 四组对照实验（每组重复 %d 次取均值）" % args.repeat)
    print("=" * 100)
    for cfg in configs:
        runs = []
        for r in range(args.repeat):
            tasks = build_workload(seed=42 + r)
            runs.append(run_group(cfg, tasks, seed=42 + r))
        # 汇总
        merged = {"group": cfg.name}
        for key in ("elapsed", "throughput", "quick_p50", "quick_p95", "deep_p50",
                    "finished", "llm_calls", "429_rate", "recovery_time",
                    "lost_steps", "duplicate_side_effects", "duplicate_prevented"):
            vals = [x[key] for x in runs if isinstance(x.get(key), (int, float))]
            merged[key] = round(sum(vals) / len(vals), 4) if vals else None
        merged["runs"] = runs
        all_results.append(merged)

        print()
        print("【%s】" % cfg.name)
        print("  吞吐 %.2f 任务/秒 | 完成 %s/%s | 总耗时 %.3fs" % (
            merged["throughput"], merged["finished"], runs[0]["total_tasks"], merged["elapsed"]))
        print("  快速问答 p50 %.4fs / p95 %.4fs | 深度分析 p50 %s" % (
            merged["quick_p50"] or 0, merged["quick_p95"] or 0, merged["deep_p50"]))
        print("  LLM 调用 %s 次 | 429 比例 %.2f%%" % (
            merged["llm_calls"], (merged["429_rate"] or 0) * 100))
        if cfg.checkpoint:
            print("  恢复耗时 %.4fs | 丢失步骤 %s | 重复副作用 %s | 被幂等拦下的重放 %s" % (
                merged["recovery_time"], merged["lost_steps"],
                merged["duplicate_side_effects"], merged["duplicate_prevented"] or 0))

    print()
    print("=" * 100)
    print("对比摘要")
    print("=" * 100)
    print("%-14s %10s %12s %12s %10s" % ("组别", "吞吐", "quick-p50", "quick-p95", "429率"))
    for r in all_results:
        print("%-14s %10.2f %12.4f %12.4f %9.2f%%" % (
            r["group"], r["throughput"] or 0,
            r["quick_p50"] or 0, r["quick_p95"] or 0, (r["429_rate"] or 0) * 100))

    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(all_results, f, ensure_ascii=False, indent=2, default=str)
        print("\n结果已写入 %s" % args.json)


if __name__ == "__main__":
    main()
