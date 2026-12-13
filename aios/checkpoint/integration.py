"""
Checkpoint 与 syscall 执行层的接线。

对外只暴露 `run_guarded(...)`：把「一次 syscall 执行」包成「一个 checkpoint 步骤」。
    begin_step → 执行 → commit_step
执行抛异常时把该步骤标记为 NEED_CONFIRM（而不是静默成功）。

run_id 的来源：
  - 显式设置：`set_run_context(run_id)`（实验/网站提交任务时设置）
  - 未设置时退化为 agent_name（单 Agent 场景足够）
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any, Callable, Optional

from .manager import get_checkpoint_manager

_run_ctx = threading.local()


def set_run_context(run_id: Optional[str], resume_step: int = 0) -> None:
    """设置当前线程的 run 上下文。"""
    _run_ctx.run_id = run_id
    _run_ctx.step_idx = resume_step


def clear_run_context() -> None:
    _run_ctx.run_id = None
    _run_ctx.step_idx = 0


def current_run() -> Optional[str]:
    return getattr(_run_ctx, "run_id", None)


def _next_step_idx() -> int:
    idx = getattr(_run_ctx, "step_idx", 0) + 1
    _run_ctx.step_idx = idx
    return idx


def _describe(query: Any) -> tuple:
    """从 query 里提取 (步骤类型, 工具名, 参数指纹源)。"""
    cls_name = type(query).__name__
    action = getattr(query, "action_type", None)
    operation = getattr(query, "operation_type", None)
    tool_calls = getattr(query, "tool_calls", None)
    tool_name = cls_name
    if tool_calls:
        try:
            tool_name = str(tool_calls[0].name)
        except Exception:
            tool_name = f"{cls_name}:{action}"
    elif action:
        tool_name = f"{cls_name}:{action}"
    elif operation:
        tool_name = f"{cls_name}:{operation}"

    payload = {
        "action_type": action,
        "operation_type": operation,
        "messages": getattr(query, "messages", None),
        "tool_calls": str(tool_calls),
        "params": getattr(query, "params", None),
    }
    return cls_name, tool_name, payload


@contextmanager
def checkpoint_at_workflow_boundary():
    previous = getattr(_run_ctx, "workflow_managed", False)
    _run_ctx.workflow_managed = True
    try:
        yield
    finally:
        _run_ctx.workflow_managed = previous


def run_guarded(agent_name: str, query: Any, call: Callable[[], Any]) -> Any:
    """
    包一个 syscall 执行的 checkpoint 守卫。

    与直接调用 `call()` 的唯一区别：成功/失败都会留下持久化记录。
    """
    if getattr(_run_ctx, "workflow_managed", False):
        return call()
    manager = get_checkpoint_manager()
    if not manager.enabled:
        return call()

    run_id = current_run() or agent_name
    step_type, tool_name, payload = _describe(query)
    step_idx = _next_step_idx()

    record = manager.begin_step(run_id, step_idx, step_type, tool_name, payload)
    try:
        result = call()
    except Exception as e:
        manager.mark_need_confirm(run_id, record, f"执行抛出异常：{type(e).__name__}: {e}")
        raise
    manager.commit_step(run_id, record, _shrink(result))
    return result


def _shrink(result: Any) -> Any:
    """结果可能很大（含 messages），落盘前裁剪成可 JSON 化的摘要。"""
    if isinstance(result, dict):
        out = {}
        for k, v in result.items():
            if k in ("messages", "raw", "trace"):
                out[k] = f"<{type(v).__name__} len={len(v) if hasattr(v, '__len__') else '?'}>"
            else:
                out[k] = _shrink(v) if isinstance(v, (dict, list)) else _jsonable(v)
        return out
    if isinstance(result, (list, tuple)):
        return [_shrink(v) for v in result]
    return _jsonable(result)


def _jsonable(v: Any) -> Any:
    for t in (str, int, float, bool, type(None)):
        if isinstance(v, t):
            return v
    return str(v)[:500]
