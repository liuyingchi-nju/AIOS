"""
多级反馈队列（MLFQ）调度器。

设计要点（对应课程知识点：处理机调度 / 时间片 / 优先级 / 老化 / 公平与饥饿）：

  队列        典型任务                     时间片（连续执行的 syscall 数）
  Q0 交互      快速问答（1-3 次模型调用）      1
  Q1 批量      中等任务                       3
  Q2 长任务    多步骤深度分析                  6

  规则：
  1. 新任务按 task_classifier 的判定进入对应队列；
  2. 每个队列只允许连续执行 `time_slice` 个 syscall，用完后降级到下一级队列
     （Q2 用完后原地轮转，不再降级）；
  3. 防饥饿：① 老化——任务在队列中等待超过 `aging_threshold` 秒则提升一级；
            ② 保留份额——Q0/Q1 的调度总量不超过 `1 - long_task_share`，
               保证 Q2 至少拿到 `long_task_share` 的调度机会。

  指标采集：每个 syscall 的入队时刻、开始执行时刻、所在队列、是否被降级、
  是否由老化提升，全部记录在 `self.stats.syscalls`，供实验脚本统计
  p50/p95 延迟、队列分布、最长等待与饥饿情况。
"""

import time
import traceback
import logging
from collections import deque
from queue import Empty
from dataclasses import dataclass, field
from threading import Lock
from typing import Any, Callable, Dict, List, Optional

from .base import BaseScheduler
from .quota_dispatch import process_quota_requests

logger = logging.getLogger(__name__)

# 队列编号：0 最高优先级
PRIORITY_HIGH = 0   # 交互
PRIORITY_MID = 1    # 批量
PRIORITY_LOW = 2    # 长任务
NUM_QUEUES = 3


@dataclass
class TaskRecord:
    """单个 syscall 的调度记录（供指标统计）。"""
    task_id: int
    agent_name: str
    syscall_type: str
    queue: int
    enqueue_time: float
    arrive_time: float = 0.0        # 首次入队时刻（用于真实等待时间，不随老化重置）
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    demoted: int = 0          # 被降级次数
    promoted: int = 0         # 被老化提升次数
    slices_used: int = 0

    @property
    def wait_time(self) -> float:
        # 用 arrive_time 而不是 enqueue_time：老化提升会重置 enqueue_time，
        # 若用它计算等待时间会严重低估真实排队时长。
        base = self.arrive_time or self.enqueue_time
        if self.start_time is None:
            return time.time() - base
        return self.start_time - base

    @property
    def latency(self) -> Optional[float]:
        if self.end_time is None:
            return None
        return self.end_time - self.enqueue_time


@dataclass
class MLFQStats:
    """调度器运行期统计。"""
    syscalls: Dict[int, TaskRecord] = field(default_factory=dict)
    dispatch_counts: List[int] = field(default_factory=lambda: [0] * NUM_QUEUES)
    demotions: int = 0
    promotions: int = 0
    _next_id: int = 0
    _lock: Lock = field(default_factory=Lock)

    def new_id(self) -> int:
        with self._lock:
            self._next_id += 1
            return self._next_id

    def snapshot(self) -> Dict[str, Any]:
        """导出可 JSON 序列化的统计快照。"""
        waits = [r.wait_time for r in self.syscalls.values()]
        latencies = [r.latency for r in self.syscalls.values() if r.latency is not None]
        return {
            "total_syscalls": len(self.syscalls),
            "dispatch_counts": dict(enumerate(self.dispatch_counts)),
            "demotions": self.demotions,
            "promotions": self.promotions,
            "wait_times": waits,
            "latencies": latencies,
            "max_wait": max(waits) if waits else 0.0,
            "avg_wait": sum(waits) / len(waits) if waits else 0.0,
            "avg_latency": sum(latencies) / len(latencies) if latencies else 0.0,
        }


class MLFQScheduler(BaseScheduler):
    """
    多级反馈队列调度器。

    与 FIFO/RR 的区别：请求不直接从全局队列取走执行，而是先进入本调度器的
    内部优先队列，再由 `_dispatch` 按优先级 / 时间片 / 老化 / 保留份额选择。
    """

    def __init__(
        self,
        *args,
        time_slices: Optional[List[int]] = None,
        aging_threshold: float = 2.0,
        long_task_share: float = 0.3,
        task_classifier: Optional[Callable[[Any], int]] = None,
        **kwargs,
    ):
        """
        Args:
            *args: 传给 BaseScheduler
            time_slices: 三个队列各自的时间片（连续执行的 syscall 数），默认 [1, 3, 6]
            aging_threshold: 老化阈值（秒），等待超过该值提升一级
            long_task_share: 长任务（Q2）最低保留的调度份额，0~1
            task_classifier: 自定义分类函数，输入 syscall 返回 0/1/2；
                             默认按 agent_name 中的关键字判定
            **kwargs: 传给 BaseScheduler
        """
        super().__init__(*args, **kwargs)
        self.time_slices = list(time_slices) if time_slices else [1, 3, 6]
        if len(self.time_slices) != NUM_QUEUES:
            raise ValueError("time_slices 必须包含 3 个元素")
        self.aging_threshold = aging_threshold
        self.long_task_share = max(0.0, min(1.0, long_task_share))
        # 把"保留份额"换算成"高优先级连续调度几次后必须让位一次"：
        # 份额 0.3 → 每 3 次高优先级调度让 1 次给 Q2（≈25% 给长任务），
        # 份额 0.5 → 每 1 次让 1 次（50%）。至少为 1，避免份额为 0 时永久让位。
        if self.long_task_share <= 0.0:
            self._low_queue_patience = 10 ** 9        # 不保留份额
        elif self.long_task_share >= 1.0:
            self._low_queue_patience = 1
        else:
            self._low_queue_patience = max(1, int(round((1.0 - self.long_task_share) / self.long_task_share)))
        self.task_classifier = task_classifier or self._default_classifier

        # 每种 syscall 类型一组三级队列
        self.queues: Dict[str, List[deque]] = {
            "LLM": [deque() for _ in range(NUM_QUEUES)],
            "Memory": [deque() for _ in range(NUM_QUEUES)],
            "Storage": [deque() for _ in range(NUM_QUEUES)],
            "Tool": [deque() for _ in range(NUM_QUEUES)],
        }
        self.stats = MLFQStats()
        self._lock = Lock()
        # 保留份额的实现：连续调度 Q0/Q1 的次数达到该上限后，强制调度一次 Q2
        self._high_streak = 0

    # ------------------------------------------------------------------
    # 分类
    # ------------------------------------------------------------------
    @staticmethod
    def _default_classifier(syscall: Any) -> int:
        """
        默认分类：按 agent_name / query 中的关键字判断任务类型。

        - 快速问答类（quick / interactive / qa / chat）→ Q0
        - 长任务类（long / deep / research / report / analyze）→ Q2
        - 其余 → Q1
        """
        name = str(getattr(syscall, "agent_name", "")).lower()
        if name == "paper_web_quick":
            return PRIORITY_HIGH
        if name == "paper_web_deep":
            return PRIORITY_LOW
        query_repr = str(getattr(syscall, "query", "")).lower()
        blob = name + " " + query_repr

        long_keys = ("long", "deep", "research", "report", "analyze", "analysis")
        quick_keys = ("quick", "interactive", "qa", "chat")

        for k in long_keys:
            if k in blob:
                return PRIORITY_LOW
        for k in quick_keys:
            if k in blob:
                return PRIORITY_HIGH
        return PRIORITY_MID

    # ------------------------------------------------------------------
    # 入队 / 出队
    # ------------------------------------------------------------------
    def _enqueue(self, syscall_type: str, syscall: Any, *, payload=None) -> TaskRecord:
        queue_idx = int(self.task_classifier(syscall))
        queue_idx = max(0, min(NUM_QUEUES - 1, queue_idx))
        now = time.time()
        record = TaskRecord(
            task_id=self.stats.new_id(),
            agent_name=str(getattr(syscall, "agent_name", "unknown")),
            syscall_type=syscall_type,
            queue=queue_idx,
            enqueue_time=now,
            arrive_time=now,
        )
        with self._lock:
            self.stats.syscalls[record.task_id] = record
            self.queues[syscall_type][queue_idx].append((record, syscall if payload is None else payload))
        return record

    def _apply_aging(self, syscall_type: str) -> None:
        """把等待过久的任务提升一级（Q0 不再提升）。"""
        now = time.time()
        with self._lock:
            for q in range(1, NUM_QUEUES):
                queue = self.queues[syscall_type][q]
                keep = deque()
                promoted = []
                for record, syscall in queue:
                    if now - record.enqueue_time >= self.aging_threshold:
                        promoted.append((record, syscall))
                    else:
                        keep.append((record, syscall))
                self.queues[syscall_type][q] = keep
                for record, syscall in promoted:
                    record.promoted += 1
                    record.queue = q - 1
                    record.enqueue_time = now     # 重置计时，避免立刻再次老化
                    self.stats.promotions += 1
                    self.queues[syscall_type][q - 1].append((record, syscall))

    def _pop_next(self, syscall_type: str, *, attempt=None) -> Optional[tuple]:
        """Choose a ready request; quota waiters retain their queue positions."""
        if attempt is None:
            self._apply_aging(syscall_type)

        with self._lock:
            queues = self.queues[syscall_type]
            order = range(NUM_QUEUES)
            if self._high_streak >= self._low_queue_patience:
                order = (PRIORITY_LOW, PRIORITY_HIGH, PRIORITY_MID)
            for q in order:
                for index, (record, payload) in enumerate(queues[q]):
                    outcome = "run" if attempt is None else attempt(record, payload)
                    if outcome == "wait":
                        continue
                    del queues[q][index]
                    if outcome == "run":
                        self.stats.dispatch_counts[q] += 1
                        self._high_streak = 0 if q == PRIORITY_LOW else self._high_streak + 1
                    return record, payload
        return None

    def _requeue(self, syscall_type, record, payload, *, demote):
        with self._lock:
            if demote and record.queue < PRIORITY_LOW:
                record.queue += 1
                record.demoted += 1
                self.stats.demotions += 1
            record.enqueue_time = time.time()
            self.queues[syscall_type][record.queue].append((record, payload))

    def _requeue_after_slice(self, syscall_type: str, record: TaskRecord, syscall: Any) -> None:
        """时间片用完未完成 → 降级一层（Q2 原地轮转）。"""
        self._requeue(syscall_type, record, syscall, demote=True)

    # ------------------------------------------------------------------
    # 执行
    # ------------------------------------------------------------------
    def _dispatch_one(self, syscall_type: str, executor: Callable[[Any], Any]) -> bool:
        """调度并执行一个 syscall；返回 False 表示当前无任务可调度。"""
        picked = self._pop_next(syscall_type)
        if picked is None:
            return False
        record, syscall = picked
        try:
            syscall.set_status("executing")
            syscall.set_time_limit(float(self.time_slices[record.queue]))
            syscall.set_start_time(time.time())
            record.start_time = time.time()

            self.logger.log(
                f"{record.agent_name} is executing {syscall_type} syscall "
                f"(queue=Q{record.queue}, slice={self.time_slices[record.queue]}).\n",
                "executing",
            )

            response = executor(syscall)
            syscall.set_response(response)

            # 时间片降级：执行器明确报告"未完成"（如 ToolResponse.finished is False）
            # 时，本时间片已用完，降一级重新排队，不标记 done、不唤醒等待者。
            if getattr(response, "finished", True) is False:
                syscall.set_status("queued")
                self._requeue_after_slice(syscall_type, record, syscall)
                self.logger.log(
                    f"{record.agent_name} 时间片用完仍未完成，降级到 Q{record.queue}.\n",
                    "demoted",
                )
                return True

            syscall.event.set()
            syscall.set_status("done")
            syscall.set_end_time(time.time())
            record.end_time = time.time()
            record.slices_used += 1

            self.logger.log(
                f"Completed {syscall_type} syscall for {record.agent_name}. "
                f"Thread ID: {syscall.get_pid()}\n",
                "done",
            )
        except Exception as e:
            logger.error(f"Error executing {syscall_type} syscall: {e}")
            traceback.print_exc()
        return True

    def _process_requests(self, syscall_type: str, executor: Callable[[Any], Any]) -> None:
        while self.active:
            # 1) 先把全局队列里已有的请求搬进内部 MLFQ（不阻塞）
            try:
                incoming = self._get_syscalls(syscall_type)()
            except Empty:
                incoming = None
            except Exception as e:        # 取队列失败不应静默：记录后继续
                logger.warning("获取 %s 请求失败：%s", syscall_type, e)
                incoming = None
            if incoming:
                if isinstance(incoming, (list, tuple)):
                    for item in incoming:
                        self._enqueue(syscall_type, item)
                else:
                    self._enqueue(syscall_type, incoming)

            # 2) 调度执行
            if not self._dispatch_one(syscall_type, executor):
                time.sleep(0.005)

    def _get_syscalls(self, syscall_type: str) -> Callable:
        return {
            "LLM": self.get_llm_syscall,
            "Memory": self.get_memory_syscall,
            "Storage": self.get_storage_syscall,
            "Tool": self.get_tool_syscall,
        }[syscall_type]

    # ------------------------------------------------------------------
    # BaseScheduler 接口
    # ------------------------------------------------------------------
    def process_llm_requests(self) -> None:
        process_quota_requests(self.llm, self.get_llm_syscall, lambda: self.active, mlfq=self)

    def process_memory_requests(self) -> None:
        self._process_requests("Memory", self.memory_manager.address_request)

    def process_storage_requests(self) -> None:
        self._process_requests("Storage", self.storage_manager.address_request)

    def process_tool_requests(self) -> None:
        self._process_requests("Tool", self.tool_manager.address_request)

    def start(self) -> None:
        self.active = True
        self.start_processing_threads([
            self.process_llm_requests,
            self.process_memory_requests,
            self.process_storage_requests,
            self.process_tool_requests,
        ])

    def stop(self) -> None:
        self.active = False
        try:
            self.stop_processing_threads()
        except Exception as e:            # 线程异常退出时不要卡死调用方
            logger.error("停止处理线程时出错：%s", e)

    def dump_stats(self, path: Optional[str] = None) -> Dict[str, Any]:
        """导出统计快照（可写入文件供实验脚本读取）。"""
        with self._lock:
            snapshot = self.stats.snapshot()
        if path:
            import json
            with open(path, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, ensure_ascii=False, indent=2)
        return snapshot
