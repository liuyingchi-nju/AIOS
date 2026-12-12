# 反馈调度（MLFQ）与持久化断点续跑（Checkpoint）

> 贡献范围：反馈调度 + 持久化断点续跑（代码 / 设计 / 实验验证）
> 对接：与 API 限流部分共用同一条 Agent 调用链；四组实验中的 B/C/D 组分别打开限流、调度、checkpoint

---

## 1. 反馈调度：多级反馈队列

### 1.1 为什么不是简单的优先级队列

原始 AIOS 提供 FIFO 与轮转（RR）两种调度，都是"先来先处理 / 均分时间片"。在混合负载下会出现两个问题：

1. **短任务被长任务阻塞** —— 一个 8 步的深度分析排在 30 个快速问答前面，交互体验直接崩
2. **长任务被饿死** —— 如果只做优先级，长任务永远排在最后，直到所有短任务清空

MLFQ 同时解决这两点：**短任务靠高优先级快速通过，长任务靠保留份额保证持续推进**。

### 1.2 设计

| 队列 | 任务类型 | 时间片（连续 syscall 数） | 降级规则 |
|---|---|---|---|
| Q0 | 交互（快速问答） | 1 | 用完 → Q1 |
| Q1 | 批量（中等任务） | 3 | 用完 → Q2 |
| Q2 | 长任务（深度分析） | 6 | 原地轮转，不再降级 |

**两条防饥饿机制（必须同时存在）**

1. **老化提升**：任务在队列中等待超过 `aging_threshold`（默认 2s）→ 提升一级。
   只靠老化不够：长任务被提升一次、执行一个时间片后又被降回 Q2，实际拿到的 CPU 仍然极少。
2. **保留份额**：Q0/Q1 每连续调度 `low_queue_patience`（默认 1）次，强制让出一次给 Q2，
   保证长任务至少拿到 `long_task_share`（默认 30%）的调度机会。

### 1.3 实现位置

```
aios/scheduler/mlfq_scheduler.py     # MLFQScheduler（约 330 行）
aios/hooks/modules/scheduler.py      # mlfq_scheduler / mlfq_scheduler_nonblock 两个入口
aios/scheduler/__init__.py           # 导出 MLFQScheduler
```

关键方法：

- `_default_classifier(syscall)`：按 `agent_name` / `query` 关键字分类到 Q0/Q1/Q2（可替换）
- `_enqueue` / `_pop_next` / `_apply_aging` / `_requeue_after_slice`：队列核心操作
- `stats`（`MLFQStats`）：记录每个 syscall 的入队/开始/结束时刻、所在队列、降级/提升次数
- `dump_stats(path)`：导出 JSON 快照（实验脚本读取）

### 1.4 指标采集

每个 syscall 都被记录成 `TaskRecord`：

| 字段 | 含义 |
|---|---|
| `enqueue_time` / `start_time` / `end_time` | 用于算等待时间与端到端延迟 |
| `queue` | 当前所在队列（Q0/Q1/Q2） |
| `demoted` / `promoted` | 被降级/被老化提升的次数 |
| `slices_used` | 已消耗的时间片数 |

`snapshot()` 输出：`total_syscalls`、`dispatch_counts`（各队列调度次数）、`demotions`、`promotions`、`max_wait`、`avg_wait`、`avg_latency`。

---

## 2. 持久化断点续跑：Checkpoint

### 2.1 要解决的核心问题

"每完成一步就写 Redis"这个朴素做法有一个**致命空窗**：

```
执行工具（有副作用）→ ✅ 完成 → ❌ 进程被 kill → 结果没写进 Redis
→ 恢复后按"最后完成步骤"回放 → 这一步被重做 → 副作用重复
```

### 2.2 两阶段写（解决"恰好一次"）

```
① begin_step()     执行前：写「意图记录」到 Redis（status = PENDING，含参数指纹）
② 执行 LLM / Tool / Memory / Storage
③ commit_step()    执行后：写「结果记录」（status = DONE），并追加到 steps 列表
④ recover()        恢复时扫描意图记录：
                    - 有意图无结果（PENDING）→ 说明"做了但不确定"
                    - 可查证的操作（写文件）→ 由上层校验后再决定是否重做
                    - 不可查证的（发邮件/下单）→ 标记 NEED_CONFIRM，默认不自动重做
```

### 2.3 幂等去重

每次工具调用以 `工具名:参数指纹(SHA-256)` 记入 Redis SET（`ckpt:{run}:seen`）。
恢复重放时命中 seen 就跳过，避免重复产生副作用。

### 2.4 Redis 键设计

```
ckpt:{run}:meta        起止时间 / 目标 / 模型版本 / 状态
ckpt:{run}:steps       LIST，已完成的步骤（倒序 push，读出时反转）
ckpt:{run}:intent:{n}  第 n 步的意图/结果记录（PENDING → DONE / NEED_CONFIRM）
ckpt:{run}:seen        SET，已产生副作用的调用指纹
```

TTL 默认 7 天。

### 2.5 降级策略

Redis 不可用时自动退化为进程内字典：**任务仍能完整跑完，只是失去跨重启恢复能力**，
降级次数记入 `stats["degraded_count"]`，实验报告需体现这一点。

### 2.6 实现位置

```
aios/checkpoint/manager.py       # CheckpointStore（Redis + 降级）+ CheckpointManager（两阶段 + 恢复）
aios/checkpoint/integration.py   # run_guarded()：把一个 syscall 执行包成 checkpoint 步骤
aios/checkpoint/__init__.py      # 导出
aios/syscall/syscall.py          # execute_request 包装（原逻辑改名 _execute_request_inner）
```

接入方式（`syscall.py`）：

```python
def execute_request(self, agent_name, query):
    from aios.checkpoint.integration import run_guarded
    return run_guarded(agent_name, query,
                       lambda: self._execute_request_inner(agent_name, query))
```

`run_id` 的来源：`set_run_context(run_id)` 显式设置；未设置时退化为 `agent_name`。

---

## 3. 测试

```bash
python -m pytest tests/test_mlfq_scheduler.py tests/test_checkpoint.py -v
```

**19 passed**：
- MLFQ 13 项：分类（6 组参数化）、交互先于长任务、保留份额、时间片降级、Q2 原地轮转、老化提升、老化不误提、统计快照
- Checkpoint 6 项：两阶段写、幂等去重、恢复（含 PENDING）、NEED_CONFIRM、无 Redis 降级、统计快照

---

## 4. 与组员 API 限流的对接

两组改进挂在**同一条 syscall 链**上，顺序是：

```
请求 → 【配额准入：限流器】→ 【反馈调度：MLFQ】→ 【执行：LLM/Tool/Memory/Storage】→ 【Checkpoint：每步落盘】
```

- 限流器在 `aios/llm_core/adapter.py` 的模型调用入口（由负责限流的同学实现）
- MLFQ 在 `aios/scheduler/`（本文件）
- Checkpoint 在 `aios/syscall/syscall.py`（本文件）

三者互不侵入：限流决定"能不能发"，调度决定"先发哪个"，checkpoint 决定"发了之后怎么记住"。

---

## 5. 使用方式

```bash
# 单测
python -m pytest tests/test_mlfq_scheduler.py tests/test_checkpoint.py -v

# 实验（四组对照）
PYTHONPATH=. python experiments/harness.py --repeat 3 --json experiments/results.json
```

切换调度器（在 `runtime/launch.py` 或 hook 调用处）：

```python
from aios.hooks.modules.scheduler import mlfq_scheduler_nonblock
scheduler = mlfq_scheduler_nonblock(params)   # 替代 rr_scheduler_nonblock / fifo_scheduler_nonblock
scheduler.start()
```

启用 checkpoint：

```python
from aios.checkpoint.manager import set_checkpoint_manager, CheckpointManager
set_checkpoint_manager(CheckpointManager())          # 默认连接 localhost:6379
# 或显式指定 run_id：
from aios.checkpoint.integration import set_run_context
set_run_context("task-42")
```
