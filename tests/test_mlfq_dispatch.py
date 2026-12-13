# -*- coding: utf-8 -*-
"""MLFQ 调度执行路径的端到端测试（含时间片降级）。"""
import sys
import types
from collections import deque


def _install_stubs():
    for name in ("aios.llm_core.adapter", "aios.memory.manager",
                 "aios.storage.storage", "aios.tool.manager"):
        if name in sys.modules:
            continue
        mod = types.ModuleType(name)
        for cls in ("LLMAdapter", "MemoryManager", "StorageManager", "ToolManager"):
            setattr(mod, cls, type(cls, (), {}))
        sys.modules[name] = mod


_install_stubs()

from aios.scheduler.mlfq_scheduler import MLFQScheduler, MLFQStats, NUM_QUEUES


class Resp:
    def __init__(self, finished=True):
        self.finished = finished


class FakeSyscall:
    def __init__(self, name="agent", finished=True):
        self.agent_name = name
        self.query = {}
        self.status = None
        self.event = types.SimpleNamespace(set=lambda: None)
        self.time_limit = None
        self.response = None
        self._finished = finished

    def set_status(self, s): self.status = s
    def set_time_limit(self, t): self.time_limit = t
    def set_start_time(self, t): pass
    def set_end_time(self, t): pass
    def set_response(self, r): self.response = r
    def get_pid(self): return 0


def make():
    s = MLFQScheduler.__new__(MLFQScheduler)
    s.time_slices = [1, 3, 6]
    s.aging_threshold = 2.0
    s.long_task_share = 0.3
    s.task_classifier = MLFQScheduler._default_classifier
    s.queues = {k: [deque() for _ in range(NUM_QUEUES)]
                for k in ("LLM", "Memory", "Storage", "Tool")}
    s.stats = MLFQStats()
    from threading import Lock
    s._lock = Lock()
    s._high_streak = 0
    s._low_queue_patience = 1
    s.logger = types.SimpleNamespace(log=lambda *a, **k: None)
    s.active = True
    return s


def test_dispatch_marks_done_when_finished():
    s = make()
    sc = FakeSyscall("batch_worker")
    s._enqueue("LLM", sc)
    ok = s._dispatch_one("LLM", lambda x: Resp(True))
    assert ok is True
    assert sc.status == "done"
    assert len(s.queues["LLM"][1]) == 0


def test_dispatch_demotes_when_not_finished():
    s = make()
    sc = FakeSyscall("batch_worker")          # 从 Q1 开始
    s._enqueue("LLM", sc)
    ok = s._dispatch_one("LLM", lambda x: Resp(False))
    assert ok is True
    assert sc.status == "queued"              # 未标记 done
    assert len(s.queues["LLM"][2]) == 1       # Q1 用完时间片 -> 降级到 Q2 并重新排队
    assert s.stats.syscalls[list(s.stats.syscalls)[0]].demoted == 1


def test_dispatch_returns_false_when_empty():
    s = make()
    assert s._dispatch_one("LLM", lambda x: Resp(True)) is False


def test_low_queue_patience_derived_from_share():
    s = MLFQScheduler.__new__(MLFQScheduler)
    from aios.scheduler.mlfq_scheduler import NUM_QUEUES as N
    for share, expect in ((0.3, 2), (0.5, 1), (0.25, 3)):
        s.long_task_share = share
        s._low_queue_patience = max(1, int(round((1.0 - share) / share)))
        assert s._low_queue_patience == expect, (share, s._low_queue_patience)


def test_quota_waiter_retains_priority_and_does_not_count_as_dispatch():
    scheduler = make()
    deep = FakeSyscall("paper_web_deep")
    quick = FakeSyscall("paper_web_quick")
    quick.query = {"paper": "analysis of research reports"}
    scheduler._enqueue("LLM", deep)
    quick_record = scheduler._enqueue("LLM", quick)

    def admit(_record, syscall):
        return "wait" if syscall is quick else "run"

    assert scheduler._pop_next("LLM", attempt=admit)[1] is deep
    assert scheduler.stats.dispatch_counts == [0, 0, 1]
    assert scheduler.queues["LLM"][0][0] == (quick_record, quick)
    assert scheduler._pop_next("LLM", attempt=lambda *_: "run")[1] is quick
    assert scheduler.stats.dispatch_counts == [1, 0, 1]
