# -*- coding: utf-8 -*-
"""
Checkpoint 单元测试。

覆盖：两阶段写 / 幂等去重 / 恢复（含 PENDING 处理）/ Redis 不可用时降级 / 统计。
运行环境没有 Redis 时走降级路径，测试同样有效。
"""

import pytest

from aios.checkpoint.manager import (
    CheckpointManager,
    CheckpointStore,
    StepRecord,
    STEP_DONE,
    STEP_NEED_CONFIRM,
    STEP_PENDING,
)


def make_manager():
    # host 指向一个必然不通的端口 → 强制走内存降级
    store = CheckpointStore(host="127.0.0.1", port=1, prefix="ckpt-test")
    return CheckpointManager(store=store)


# ----------------------------------------------------------------------
# 1. 两阶段写
# ----------------------------------------------------------------------
def test_two_phase_write():
    m = make_manager()
    m.start_run("run-1", goal="demo", total_steps=3)

    rec = m.begin_step("run-1", 1, "Tool", "write_file", {"path": "a.txt"})
    assert rec.status == STEP_PENDING

    # 执行前：意图记录存在
    raw = m.store.get_json(m.store._key("run-1", "intent", "1"))
    assert raw is not None and raw["status"] == STEP_PENDING

    m.commit_step("run-1", rec, {"ok": True})
    raw = m.store.get_json(m.store._key("run-1", "intent", "1"))
    assert raw["status"] == STEP_DONE
    assert m.stats["steps_written"] == 1


# ----------------------------------------------------------------------
# 2. 幂等去重
# ----------------------------------------------------------------------
def test_idempotency():
    m = make_manager()
    m.start_run("run-2")
    args = {"path": "b.txt"}
    assert not m.is_duplicate("run-2", "write_file", args)

    rec = m.begin_step("run-2", 1, "Tool", "write_file", args)
    m.commit_step("run-2", rec, {"ok": True})

    assert m.is_duplicate("run-2", "write_file", args)
    assert not m.is_duplicate("run-2", "write_file", {"path": "c.txt"})
    assert m.stats["duplicate_skips"] == 1


# ----------------------------------------------------------------------
# 3. 恢复：已完成步骤 + PENDING 步骤
# ----------------------------------------------------------------------
def test_recover_completed_and_pending():
    m = make_manager()
    m.start_run("run-3", total_steps=3)

    # 第 1 步正常完成
    r1 = m.begin_step("run-3", 1, "LLM", "chat", {"q": "hello"})
    m.commit_step("run-3", r1, {"response": "hi"})

    # 第 2 步只写了意图（模拟"执行中进程被杀"）
    _r2 = m.begin_step("run-3", 2, "Tool", "write_file", {"path": "x"})

    result = m.recover("run-3")
    assert result["resumable"] is True
    assert result["resume_step"] == 1              # 从第 2 步继续
    assert len(result["completed"]) == 1
    assert len(result["pending"]) == 1
    assert result["pending"][0].status == STEP_PENDING
    assert result["pending"][0].step_idx == 2


# ----------------------------------------------------------------------
# 4. 不可查证操作 → NEED_CONFIRM
# ----------------------------------------------------------------------
def test_mark_need_confirm():
    m = make_manager()
    m.start_run("run-4")
    rec = m.begin_step("run-4", 1, "Tool", "send_email", {"to": "a@b.c"})
    m.mark_need_confirm("run-4", rec, "发送邮件不可查证")
    raw = m.store.get_json(m.store._key("run-4", "intent", "1"))
    assert raw["status"] == STEP_NEED_CONFIRM


# ----------------------------------------------------------------------
# 5. Redis 不可用时降级
# ----------------------------------------------------------------------
def test_degrades_without_redis():
    m = make_manager()
    assert m.store.using_redis is False
    m.start_run("run-5")
    rec = m.begin_step("run-5", 1, "Memory", "add_memory", {"k": "v"})
    m.commit_step("run-5", rec, {"ok": True})
    # 降级模式下依然可恢复（仅在进程内）
    result = m.recover("run-5")
    assert result["resumable"] is True
    assert len(result["completed"]) == 1


# ----------------------------------------------------------------------
# 6. 统计快照
# ----------------------------------------------------------------------
def test_snapshot():
    m = make_manager()
    m.start_run("run-6")
    rec = m.begin_step("run-6", 1, "Storage", "write", {"p": "z"})
    m.commit_step("run-6", rec, {"ok": True})
    snap = m.snapshot()
    assert snap["steps_written"] == 1
    assert snap["using_redis"] is False
    assert "degraded_count" in snap
