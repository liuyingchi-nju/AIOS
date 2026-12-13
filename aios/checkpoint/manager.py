"""
步骤级持久化 Checkpoint（断点续跑）。

设计目标
--------
AIOS 的 Agent 运行由一连串 syscall 组成（LLM / Tool / Memory / Storage）。
服务在长任务中途重启时，已完成的工作会全部作废。本模块在**每一个 syscall
成功返回后**把状态写入 Redis，重启后从最后一个已完成步骤继续。

两阶段写（解决"恰好一次"问题）
------------------------------
"执行完 → 还没来得及写 Redis → 进程被 kill" 这个空窗会导致恢复时重做，
对有副作用的工具（写文件、发请求）就是重复副作用。因此每个步骤写两次：

    ① begin_step()  执行前：写"意图记录"（PENDING + 参数指纹）
    ② 执行工具 / 调模型
    ③ commit_step() 执行后：写"结果记录"（DONE）
    ④ recover()     恢复时遇到 PENDING 的步骤：
                        - 可查证的操作（写文件）→ 交给上层校验后再决定
                        - 不可查证的操作（发邮件/下单）→ 标记 NEED_CONFIRM，
                          默认不自动重做

幂等
----
每次工具调用用 (工具名 + 参数指纹) 作为 seen-key 记入 Redis SET；恢复重放时
命中 seen 就跳过，避免重复产生副作用。

降级
----
Redis 不可用时自动退化为进程内字典（任务仍能跑完，只是失去跨重启恢复能力），
并把降级次数记录在 stats 里，实验报告需要体现这一点。
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# 步骤状态
STEP_PENDING = "PENDING"
STEP_DONE = "DONE"
STEP_NEED_CONFIRM = "NEED_CONFIRM"

# run 状态
RUN_RUNNING = "RUNNING"
RUN_DONE = "DONE"
RUN_INTERRUPTED = "INTERRUPTED"


def _fingerprint(obj: Any) -> str:
    """对任意参数生成稳定指纹（用于幂等判定）。"""
    try:
        blob = json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)
    except Exception:
        blob = str(obj)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


@dataclass
class StepRecord:
    step_idx: int
    step_type: str            # LLM / Tool / Memory / Storage
    tool_name: str
    args_fingerprint: str
    status: str = STEP_PENDING
    result: Any = None
    started_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "step_idx": self.step_idx,
            "step_type": self.step_type,
            "tool_name": self.tool_name,
            "args_fingerprint": self.args_fingerprint,
            "status": self.status,
            "result": self.result,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "StepRecord":
        return cls(**d)


class CheckpointStore:
    """Redis 后端；不可用时退化为内存字典。"""

    def __init__(self, host: str = "localhost", port: int = 6379,
                 db: int = 0, prefix: str = "ckpt", ttl: int = 7 * 24 * 3600,
                 *, redis_url: str | None = None, required: bool = False):
        self.required = required
        self.prefix = prefix
        self.ttl = ttl
        self.degraded_count = 0
        self._memory: Dict[str, Any] = {}
        self._lock = threading.Lock()
        self._redis = None
        try:
            import redis  # 延迟导入，未安装时直接降级
            options = dict(socket_connect_timeout=1, socket_timeout=1, decode_responses=True)
            client = (redis.Redis.from_url(redis_url, **options) if redis_url
                      else redis.Redis(host=host, port=port, db=db, **options))
            client.ping()
            self._redis = client
            logger.info("CheckpointStore: 已连接 Redis %s:%s/%s", host, port, db)
        except Exception as e:
            if self.required:
                raise RuntimeError("Redis checkpoint backend is unavailable") from e
            logger.warning("CheckpointStore: Redis 不可用（%s），降级为内存模式", e)
            self._redis = None

    # ---------------- 基础原语 ----------------
    @property
    def using_redis(self) -> bool:
        return self._redis is not None

    def _key(self, *parts: str) -> str:
        return ":".join([self.prefix, *parts])

    def _run(self, fn, fallback):
        """统一处理 Redis 调用失败 → 降级。"""
        if self._redis is None:
            return fallback()
        try:
            return fn(self._redis)
        except Exception as e:
            if self.required:
                self.degraded_count += 1
                raise RuntimeError("Redis checkpoint operation failed") from e
            logger.warning("Redis 操作失败（%s），本次降级", e)
            self.degraded_count += 1
            self._redis = None
            return fallback()

    def save_completed_step(self, run_id: str, record: StepRecord) -> None:
        intent = self._key(run_id, "intent", str(record.step_idx))
        steps = self._key(run_id, "steps")
        seen = self._key(run_id, "seen")
        fingerprint = f"{record.tool_name}:{record.args_fingerprint}"
        data = record.to_dict()
        payload = json.dumps(data, ensure_ascii=False, default=str)

        def persist(client):
            with client.pipeline() as pipe:
                pipe.set(intent, payload, ex=self.ttl)
                pipe.lpush(steps, payload)
                pipe.expire(steps, self.ttl)
                pipe.sadd(seen, fingerprint)
                pipe.expire(seen, self.ttl)
                pipe.execute()

        def fallback():
            self.set_json(intent, data)
            self.lpush_json(steps, data)
            self.sadd(seen, fingerprint)

        self._run(persist, fallback)

    def set_json(self, key: str, value: Any) -> None:
        payload = json.dumps(value, ensure_ascii=False, default=str)

        def _fallback():
            with self._lock:
                self._memory[key] = payload

        self._run(lambda r: r.set(key, payload, ex=self.ttl), _fallback)

    def get_json(self, key: str) -> Optional[Any]:
        def _fallback():
            with self._lock:
                return self._memory.get(key)

        payload = self._run(lambda r: r.get(key), _fallback)
        if payload is None:
            return None
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        try:
            return json.loads(payload)
        except Exception:
            return payload

    def delete(self, *keys: str) -> None:
        def _fallback():
            with self._lock:
                for k in keys:
                    self._memory.pop(k, None)

        self._run(lambda r: r.delete(*keys) if keys else 0, _fallback)

    def sismember(self, key: str, member: str) -> bool:
        def _fallback():
            with self._lock:
                return member in self._memory.get(key, set())

        return bool(self._run(lambda r: r.sismember(key, member), _fallback))

    def sadd(self, key: str, member: str) -> None:
        def _fallback():
            with self._lock:
                self._memory.setdefault(key, set()).add(member)

        self._run(lambda r: r.sadd(key, member), _fallback)

    def lpush_json(self, key: str, value: Any) -> None:
        payload = json.dumps(value, ensure_ascii=False, default=str)

        def _fallback():
            with self._lock:
                self._memory.setdefault(key, []).insert(0, payload)

        self._run(lambda r: r.lpush(key, payload), _fallback)

    def lrange_json(self, key: str) -> List[Any]:
        def _fallback():
            with self._lock:
                return list(self._memory.get(key, []))

        items = self._run(lambda r: r.lrange(key, 0, -1), _fallback) or []
        out = []
        for it in items:
            if isinstance(it, bytes):
                it = it.decode("utf-8")
            try:
                out.append(json.loads(it))
            except Exception:
                out.append(it)
        return out


class CheckpointManager:
    """对外的 checkpoint 接口，供 syscall 执行层调用。"""

    def __init__(self, store: Optional[CheckpointStore] = None, enabled: bool = True):
        self.store = store if store is not None else (CheckpointStore() if enabled else None)
        self.enabled = enabled
        self.stats = {
            "steps_written": 0,
            "recoveries": 0,
            "resumed_from": 0,
            "duplicate_skips": 0,
            "pending_on_recover": 0,
            "degraded": 0,
        }

    # ---------------- run 生命周期 ----------------
    def start_run(self, run_id: str, goal: str = "", total_steps: int = 0,
                  model_version: str = "") -> None:
        if not self.enabled:
            return
        self.store.set_json(self.store._key(run_id, "meta"), {
            "run_id": run_id,
            "goal": goal,
            "total_steps": total_steps,
            "model_version": model_version,
            "status": RUN_RUNNING,
            "started_at": time.time(),
        })

    def finish_run(self, run_id: str) -> None:
        if not self.enabled:
            return
        meta = self.store.get_json(self.store._key(run_id, "meta")) or {}
        meta["status"] = RUN_DONE
        meta["finished_at"] = time.time()
        self.store.set_json(self.store._key(run_id, "meta"), meta)

    # ---------------- 两阶段写 ----------------
    def begin_step(self, run_id: str, step_idx: int, step_type: str,
                   tool_name: str, args: Any) -> StepRecord:
        """① 执行前：写意图记录（PENDING）。"""
        record = StepRecord(
            step_idx=step_idx,
            step_type=step_type,
            tool_name=tool_name,
            args_fingerprint=_fingerprint(args),
            status=STEP_PENDING,
        )
        if self.enabled:
            self.store.set_json(
                self.store._key(run_id, "intent", str(step_idx)),
                record.to_dict(),
            )
        return record

    def commit_step(self, run_id: str, record: StepRecord, result: Any) -> None:
        """③ 执行后：写结果记录（DONE）。"""
        record.status = STEP_DONE
        record.result = result
        record.finished_at = time.time()
        if not self.enabled:
            return
        self.store.save_completed_step(run_id, record)
        self.stats["steps_written"] += 1

    def mark_need_confirm(self, run_id: str, record: StepRecord, reason: str) -> None:
        """不可查证的操作：标记为需人工确认，不自动重做。"""
        record.status = STEP_NEED_CONFIRM
        record.result = {"reason": reason}
        if self.enabled:
            self.store.set_json(
                self.store._key(run_id, "intent", str(record.step_idx)),
                record.to_dict(),
            )

    # ---------------- 恢复 ----------------
    def recover(self, run_id: str) -> Dict[str, Any]:
        """
        恢复一个 run：返回已完成步骤数、需要处理的 PENDING 步骤。

        Returns:
            {
              "resumable": bool,
              "resume_step": int,        # 从第几步继续
              "completed": [StepRecord],
              "pending": [StepRecord],   # 执行了但不确定结果的步骤
            }
        """
        if not self.enabled:
            return {"resumable": False, "resume_step": 0, "completed": [], "pending": []}

        meta = self.store.get_json(self.store._key(run_id, "meta")) or {}
        raw_steps = self.store.lrange_json(self.store._key(run_id, "steps"))
        completed = [StepRecord.from_dict(d) for d in reversed(raw_steps)]
        completed.sort(key=lambda s: s.step_idx)

        pending: List[StepRecord] = []

        # 扫描意图记录，找出 PENDING（有意图、无结果）
        intent_keys = [s.step_idx for s in completed]
        # 已完成的最大步号
        max_done = max(intent_keys) if intent_keys else 0
        # 向后探测若干步，兜住"连续多步都处于 PENDING"的情况（默认 16 步，可配）
        probe_window = 16
        for probe in range(max_done, max_done + probe_window + 1):
            raw = self.store.get_json(self.store._key(run_id, "intent", str(probe)))
            if raw and raw.get("status") == STEP_PENDING:
                pending.append(StepRecord.from_dict(raw))

        self.stats["recoveries"] += 1
        self.stats["resumed_from"] = max_done
        self.stats["pending_on_recover"] = len(pending)
        return {
            "resumable": bool(meta) or bool(completed),
            "resume_step": max_done,
            "completed": completed,
            "pending": pending,
            "meta": meta,
        }

    def is_duplicate(self, run_id: str, tool_name: str, args: Any) -> bool:
        """检查该调用是否已产生过副作用（幂等去重）。"""
        if not self.enabled:
            return False
        key = f"{tool_name}:{_fingerprint(args)}"
        hit = self.store.sismember(self.store._key(run_id, "seen"), key)
        if hit:
            self.stats["duplicate_skips"] += 1
        return hit

    def snapshot(self) -> Dict[str, Any]:
        data = dict(self.stats)
        data["degraded_count"] = self.store.degraded_count if self.store else 0
        data["using_redis"] = bool(self.store and self.store.using_redis)
        return data


# 默认全局实例（syscall 层直接使用；实验可替换）
_default_manager: Optional[CheckpointManager] = None
_default_lock = threading.Lock()


def get_checkpoint_manager() -> CheckpointManager:
    global _default_manager
    if _default_manager is None:
        with _default_lock:
            if _default_manager is None:
                _default_manager = CheckpointManager()
    return _default_manager


def set_checkpoint_manager(manager: Optional[CheckpointManager]) -> None:
    global _default_manager
    _default_manager = manager
