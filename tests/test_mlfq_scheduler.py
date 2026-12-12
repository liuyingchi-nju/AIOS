# -*- coding: utf-8 -*-
"""
MLFQ 调度器单元测试。

只测调度逻辑本身（分类 / 优先级 / 保留份额 / 老化 / 降级），
不依赖 AIOS 的 LLM / 存储等重模块。
"""

import sys
import types
import time
from collections import deque

import pytest


# ----------------------------------------------------------------------
# 把 MLFQScheduler 依赖的重模块替换成桩，避免拖入 torch/openai 等
# ----------------------------------------------------------------------
def _install_stubs():
    for name in (
        "aios.llm_core.adapter",
        "aios.memory.manager",
        "aios.storage.storage",
        "aios.tool.manager",
    ):
        if name in sys.modules:
            continue
        mod = types.ModuleType(name)
        for cls in ("LLMAdapter", "MemoryManager", "StorageManager", "ToolManager"):
            setattr(mod, cls, type(cls, (), {}))
        sys.modules[name] = mod


_install_stubs()

from aios.scheduler.mlfq_scheduler import (  # noqa: E402
    MLFQScheduler,
    MLFQStats,
    NUM_QUEUES,
    PRIORITY_HIGH,
    PRIORITY_LOW,
    PRIORITY_MID,
)


class FakeSyscall:
    """最小 syscall 桩。"""

    def __init__(self, agent_name="agent", action_type=None, tool_name=None):
        self.agent_name = agent_name
        self.action_type = action_type
        self.query = {}
        self.status = None
        self.start_time = None
        self.end_time = None
        self.response = None
        self.time_limit = None
        self.event = types.SimpleNamespace(set=lambda: None)
        self._tool = tool_name

    def set_status(self, s):
        self.status = s

    def set_time_limit(self, t):
        self.time_limit = t

    def set_start_time(self, t):
        self.start_time = t

    def set_end_time(self, t):
        self.end_time = t

    def set_response(self, r):
        self.response = r

    def get_pid(self):
        return 0


def make_scheduler(**overrides):
    """绕过 BaseScheduler.__init__ 构造一个可用的调度器。"""
    s = MLFQScheduler.__new__(MLFQScheduler)
    s.time_slices = overrides.get("time_slices", [1, 3, 6])
    s.aging_threshold = overrides.get("aging_threshold", 2.0)
    s.long_task_share = overrides.get("long_task_share", 0.3)
    s.task_classifier = MLFQScheduler._default_classifier
    s.queues = {
        k: [deque() for _ in range(NUM_QUEUES)]
        for k in ("LLM", "Memory", "Storage", "Tool")
    }
    s.stats = MLFQStats()
    from threading import Lock
    s._lock = Lock()
    s._high_streak = 0
    s._low_queue_patience = overrides.get("low_queue_patience", 1)
    s.logger = types.SimpleNamespace(log=lambda *a, **k: None)
    s.active = True
    return s


# ----------------------------------------------------------------------
# 1. 分类
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "agent_name,expected",
    [
        ("quick_qa", PRIORITY_HIGH),
        ("interactive_chat", PRIORITY_HIGH),
        ("batch_worker", PRIORITY_MID),
        ("plain_agent", PRIORITY_MID),
        ("deep_research_agent", PRIORITY_LOW),
        ("long_report_writer", PRIORITY_LOW),
    ],
)
def test_classification(agent_name, expected):
    s = make_scheduler()
    assert s._default_classifier(FakeSyscall(agent_name)) == expected


# ----------------------------------------------------------------------
# 2. 优先级：交互任务先于长任务
# ----------------------------------------------------------------------
def test_priority_high_before_low():
    s = make_scheduler()
    s._enqueue("LLM", FakeSyscall("deep_research_agent"))
    s._enqueue("LLM", FakeSyscall("quick_qa"))
    rec, _ = s._pop_next("LLM")
    assert rec.agent_name == "quick_qa"


# ----------------------------------------------------------------------
# 3. 保留份额：高优先级连跑若干次后必须让出一次给长任务
# ----------------------------------------------------------------------
def test_reserved_share_for_long_tasks():
    s = make_scheduler(low_queue_patience=1)
    for _ in range(3):
        s._enqueue("LLM", FakeSyscall("quick_qa"))
    s._enqueue("LLM", FakeSyscall("deep_research_agent"))

    names = [s._pop_next("LLM")[0].agent_name for _ in range(4)]
    # Q2 任务必须在 4 次调度内出现
    assert "deep_research_agent" in names


# ----------------------------------------------------------------------
# 4. 时间片降级
# ----------------------------------------------------------------------
def test_demotion_after_slice():
    s = make_scheduler()
    rec = s._enqueue("LLM", FakeSyscall("batch_worker"))
    syscall = s.queues["LLM"][rec.queue][0][1]
    s._requeue_after_slice("LLM", rec, syscall)
    assert rec.queue == PRIORITY_MID + 1
    assert rec.demoted == 1


def test_low_queue_rotates_in_place():
    s = make_scheduler()
    rec = s._enqueue("LLM", FakeSyscall("deep_research_agent"))
    syscall = s.queues["LLM"][rec.queue][0][1]
    s._requeue_after_slice("LLM", rec, syscall)
    assert rec.queue == PRIORITY_LOW      # Q2 不再降级
    assert rec.demoted == 0


# ----------------------------------------------------------------------
# 5. 老化：长时间等待提升一级
# ----------------------------------------------------------------------
def test_aging_promotes_waiting_task():
    s = make_scheduler(aging_threshold=0.05)
    rec = s._enqueue("LLM", FakeSyscall("deep_research_agent"))
    time.sleep(0.1)
    s._apply_aging("LLM")
    assert rec.queue == PRIORITY_LOW - 1
    assert rec.promoted == 1


def test_aging_does_not_promote_fresh_task():
    s = make_scheduler(aging_threshold=5.0)
    rec = s._enqueue("LLM", FakeSyscall("deep_research_agent"))
    s._apply_aging("LLM")
    assert rec.queue == PRIORITY_LOW
    assert rec.promoted == 0


# ----------------------------------------------------------------------
# 6. 统计
# ----------------------------------------------------------------------
def test_stats_snapshot():
    s = make_scheduler()
    s._enqueue("LLM", FakeSyscall("quick_qa"))
    s._pop_next("LLM")
    snap = s.stats.snapshot()
    assert snap["total_syscalls"] == 1
    assert snap["dispatch_counts"][PRIORITY_HIGH] == 1
    assert snap["avg_wait"] >= 0
