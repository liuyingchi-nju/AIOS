# AIOS 论文分析系统项目说明

## 组名：OSDI课程小组
### 小组成员：刘映池 李浩铭 张子晰
> 项目仓库：<https://github.com/liuyingchi-nju/AIOS>

## 1. 项目概况

本项目基于 AIOS 构建了一个可以实际使用的论文分析网站。课题组用户上传论文后，可以执行快速问答或八步骤详细分析，查看任务状态和历史结果，并在后端发生故障后从已提交步骤继续执行。

项目不是只做调度或限流算法模拟，而是把操作系统中的三类机制接入真实请求链：

1. 用**配额准入与限流**控制共享模型账号的 RPM、TPM 和并发数，减少上游 HTTP 429。
2. 用**多级反馈队列**区分快速问答和长期分析任务，改善混合负载下的交互响应。
3. 用**Redis 步骤级 Checkpoint**保存已完成步骤，在后端重启后继续未完成工作。

此外，项目实现了 OpenAI 兼容的多 API Key 池代理，为同一公开模型配置多把上游 Key，并支持故障重试和单 Key 冷却。

主要交付包括：网站前后端、AIOS 运行时改进、Key 池代理、自动化测试、本地模拟实验和大作业文档。

## 2. 项目目标与项目分工

**项目想要解决的问题**：

| 实际问题 | 项目改进 | 对应操作系统知识 | 主要验证指标 |
|---|---|---|---|
| 并发请求超过共享账号能力，直接返回 429 | 令牌桶、滚动窗口、并发许可、反压与重试 | 资源管理、准入控制、有限缓冲、同步互斥 | 429 比例、任务完成率、峰值并发 |
| 长分析排队时，新到的短问答等待较长 | Q0/Q1/Q2 分级调度、老化、长任务保留份额 | 处理机调度、优先级、时间片、反馈队列、公平性 | 快问均值、P50/P95、等待时间、吞吐 |
| 服务重启后已完成的模型调用全部丢失 | Redis 两阶段步骤记录与恢复 | 状态保存、持久化、一致性与崩溃恢复 | 恢复时间、重复调用、已提交步骤丢失数 |

**项目分工**

|姓名|负责内容|
|---|---|
|刘映池|根据AIOS实现论文分析系统 + api-key池代理功能实现|
|李浩铭|api限流部分改进与实验设计 + 整体效果实验设计与运行|
|张子晰|反馈调度和checkpoint部分的改进与实验设计 + 相关实验运行|


## 3. 功能设计

### 3.1 用户功能

| 模块 | 功能说明 |
|---|---|
| 论文输入 | 上传 PDF、TXT、Markdown，或直接粘贴论文文本 |
| 快速问答 | 围绕论文中的单点问题调用一次模型并获得回答 |
| 详细分析 | 从摘要、贡献、方法、实验、结果、局限、复现和结论八方面生成报告 |
| 任务中心 | 显示排队、运行、完成、失败、中断状态，以及当前步骤和进度 |
| 历史与追问 | 查看最近任务、重新打开结果，并携带原论文和近期对话继续提问 |
| 文件预览 | 查看当前任务对应的原始上传文件 |
| 中断恢复 | Redis 可用时，对服务重启造成中断的详细分析执行恢复 |
| 多 Key 调用 | 对同一模型透明使用多把上游 API Key |

### 3.2 输入与输出边界

- 上传文件最大为 20 MB；抽取出的论文文本最多向模型提供 30,000 个字符，超出部分截断。
- 快速问答设置 10,000 token 的最大输出上限，并支持模型流式返回。
- 详细分析由八个相互独立的步骤组成，各步骤共享论文、历史和用户问题，但不依赖本次分析中上一步的完整输出。
- 详细分析最多使用八个工作线程；章节可以并行完成，但最终报告始终按步骤 1～8 的顺序拼接。
- 详细分析的 API 请求不设置固定输出上限；本地配额估算仍按默认 10,000 个输出 token 预留容量。

### 3.3 主要业务流程

- **快速问答**：提交论文和问题，拼接历史上下文，进入 LLMSyscall、配额准入和调度链路，模型返回后保存完整答案。
- **详细分析**：初始化八个章节并在线程池中并行分析；每步先写 `PENDING`，成功后写 `DONE` 和章节答案，全部完成后按原顺序拼接报告。
- **追问**：创建新子任务，携带原论文和近期问答，不修改原任务结果。

追问使用新子任务保存，携带原论文和前序问答，不修改原任务结果。

### 3.4 任务状态模型

- 任务：`queued → running → completed/failed`；可恢复详细分析在重启后进入 `interrupted`，恢复时回到 `queued`。
- 章节：`pending → running → done/failed`；恢复时 Redis 中已有答案的章节直接设为 `done`，其余章节重新进入线程池。

任务状态和章节快照保存在 `proc/web_tasks.json`，真正可恢复的章节结果保存在 Redis。

## 4. 系统架构

![论文分析系统架构](https://raw.githubusercontent.com/liuyingchi-nju/AIOS/main/docs/assets/paper-analysis-figs/paper-analysis-architecture.png)

系统主要分为以下层次：

| 层次 | 组件 | 职责 |
|---|---|---|
| 用户界面 | `projects/paper_analysis/web/` | 上传、对话、任务详情、状态和文件展示 |
| 业务服务 | `projects/paper_analysis/web_tasks.py` | 任务管理、章节并行、SSE、恢复与文件接口 |
| AIOS Kernel | `runtime/launch.py`、`aios/` | syscall、配额准入、调度、模型适配和 Checkpoint |
| 外部运行设施 | Key 池代理、Redis、模型 API | 上游账号路由、持久化状态和模型推理 |

一次模型请求的完整路径为：

```text
浏览器
  -> FastAPI 任务接口
  -> LLMQuery / LLMSyscall
  -> AIOS LLM 队列
  -> 配额准入
  -> FIFO 或 MLFQ 派发
  -> LLMAdapter
  -> 本地 OpenAI 兼容 Key 池代理
  -> 具体上游 Key 与模型 API
  -> 结果返回网站；详细分析步骤完成后提交 Checkpoint
```

## 5. 关键功能与实现细节

### 5.1 网站后端与任务管理

主服务在 `runtime/launch.py` 中初始化 AIOS 组件、调度器、Checkpoint 和论文网站路由。`projects/paper_analysis/site.py` 将任务路由挂载到 `/api`，并挂载静态页面。

`WebTaskStore` 用 `RLock` 保护任务字典，保存任务模式、论文文本、问题、历史、章节快照和结果，并通过临时文件替换方式写入 `proc/web_tasks.json`。服务重启时，原先处于 `queued/running` 的可恢复详细分析会被标记为 `interrupted`。PDF 通过 `pypdf` 抽取文本，上传文件保存在 `proc/paper_uploads`。

### 5.2 快速问答、详细分析与流式显示

快速问答由一次模型调用完成。适配器使用 `stream=True` 逐块回调增量，同时拼接完整回答。详细分析最多用八个线程执行八个固定步骤：每步更新章节状态、写 `PENDING`、调用模型、成功后写 `DONE`；主线程用 `as_completed()` 收集结果并按原始索引回填，因此并行完成不会打乱报告顺序。运行期间前端只显示“分析中...”，八步结束后再展示报告；任务状态通过 SSE 推送。

### 5.3 API 配额准入与令牌桶

实现位于 `aios/llm_core/rate_limiter.py`、`aios/scheduler/quota_dispatch.py` 和 `aios/llm_core/retry_policy.py`。

每个 `quota_group` 维护：

- 一个请求令牌桶：容量为 `request_burst`，按 `rpm / 60` 每秒补充；
- 一个 token 令牌桶：容量为 `token_burst`，按 `tpm / 60` 每秒补充；
- 最近 60 秒的滚动窗口，并加入可配置的时间余量吸收放行到到达上游之间的抖动；
- 当前活跃 `Permit` 集合，用于限制并发；
- `cooldown_until`，记录上游 429 后的组级冷却截止时间。

一次请求的 token 预留量按“序列化后的 messages/tools/response_format 的 UTF-8 字节数 + 最大输出预算”估算，是确定且偏保守的本地预算。

`try_acquire()` 在配额组锁内原子检查并扣除资源，结果分为 `Permit`、`Wait` 和 `Rejected`。等待请求保留在调度队列中，不占模型执行线程；某个请求等待后，本轮扫描会暂时跳过同一配额组，其他配额组仍可运行。

模型返回 429 时，适配器转为 `ModelRateLimited`。调度器按 `Retry-After` 或带随机抖动的指数退避计算重试时间，释放并发许可并让整个配额组冷却，再把请求重新排队。429 重试不会因为配额不足被算作任务降级。

### 5.4 MLFQ 调度

实现位于 `aios/scheduler/mlfq_scheduler.py`，并通过 `quota_dispatch.py` 与配额控制组合。

调度器为 `LLM`、`Memory`、`Storage`、`Tool` 分别建立三组队列：

| 队列 | 默认对象 | 时间片配置值 |
|---|---|---:|
| Q0 | 快速问答、交互任务 | 1 |
| Q1 | 中等或未识别任务 | 3 |
| Q2 | 深度分析、长任务 | 6 |

默认分类器优先识别 `paper_web_quick -> Q0`、`paper_web_deep -> Q2`；其他请求根据 agent 名和 query 中关键字分类，并允许传入自定义 `task_classifier`。

调度规则：

- 常规扫描顺序为 Q0、Q1、Q2；
- 同一队列内按入队顺序尝试派发；
- 令牌桶返回 `Wait` 的请求不移出队列，也不增加派发计数；
- 执行器报告未完成时，Q0/Q1 请求降一级，Q2 在自身轮转；
- 等待超过 2 秒的任务提升一级，并重置当前级别的等待计时；
- 高优先级连续获得两次派发后，下一轮优先尝试 Q2，以近似保留约 30% 的调度机会。

时间片值通过 syscall 的 `set_time_limit()` 传入。只有上下文管理器中断生成，或执行器明确返回 `finished=False` 时，时间片耗尽才会触发降级；否则一次模型请求会运行到完成。MLFQ 不是全局比较四类 syscall 的单一队列，而是每类请求各有三级队列；当前论文网站的主要竞争负载是 LLMSyscall。

### 5.5 Redis 步骤级 Checkpoint

实现位于 `aios/checkpoint/manager.py`、`aios/checkpoint/integration.py` 和 `projects/paper_analysis/web_tasks.py`。

步骤记录包含：步骤编号、步骤类型、工具或章节标题、参数 SHA-256 指纹、状态、结果、开始时间和结束时间。状态包括 `PENDING`、`DONE`、`NEED_CONFIRM`。

Redis 键：

```text
ckpt:{run_id}:meta
ckpt:{run_id}:steps
ckpt:{run_id}:intent:{step_idx}
ckpt:{run_id}:seen
```

两阶段写协议：

```text
begin_step()  -> 写 PENDING 意图和参数指纹
调用模型/工具
commit_step() -> 写 DONE、结果，并加入 steps 与 seen
```

`commit_step()` 使用 Redis Pipeline 一次提交结果索引、完成列表和指纹集合，默认保留 7 天。`recover()` 按步骤编号读取完成记录，并检查近期意图以识别未提交的 `PENDING` 步骤。

论文网站对八个章节显式使用 Checkpoint，并在模型调用周围设置 `checkpoint_at_workflow_boundary()`，避免 syscall 层对同一步重复自动记录。恢复接口 `/api/tasks/{id}/resume` 只接受从第 1 步起连续有效的 `DONE` 结果，随后只调度剩余章节。

参数指纹记录和 `is_duplicate()` 查询提供了重复检测基础，但当前 `run_guarded()` 没有自动命中后跳过，通用外部工具仍需上层幂等键或人工确认。流式 chunk 只用于展示，完整章节返回后才提交；因此模型输出过程中崩溃会使该章节整体重做。

### 5.6 多 API Key 池代理

`runtime/llm_key_proxy.py` 提供 OpenAI 兼容的 `/v1/chat/completions`、`/v1/embeddings`、`/v1/models` 和 `/health`。

配置中一个公开模型名可以对应多个 `deployment`，每个 deployment 可以单独指定环境变量 Key、上游模型、base URL、RPM、TPM、权重和顺序。代理把这些 deployment 交给 LiteLLM Router；当前使用 `simple-shuffle`，并配置重试、失败阈值和冷却时间。

AIOS 只连接本地代理地址，使用 `LITELLM_MASTER_KEY` 认证；上游 API Key 只存在代理进程读取的环境变量中。代理内部负责单 Key 路由、重试和失败 Key 冷却；AIOS 的令牌桶负责整个公开模型组的聚合速率和并发。`simple-shuffle` 不保证两个并发请求一定使用不同 Key，但单 Key 配额和失败重试提供额外保护。

## 6. 测试与复现

自动化测试覆盖令牌桶并发准入、429 冷却、MLFQ 分类与老化、Checkpoint 两阶段写与恢复、Key 池配置、网站并行流式和中断任务领取。主要测试位于 `tests/test_mlfq_*.py`、`tests/test_checkpoint.py`、`tests/modules/llm/test_*` 和 `projects/paper_analysis/tests/`。

实验入口位于 `projects/paper_analysis/benchmarks/`。联合实验、MLFQ 错峰实验、Checkpoint 恢复与开销实验均可通过对应 `run_*.py` 脚本重新运行；结果图表与汇总位于 `projects/paper_analysis/tests/docs/`。完整启动步骤见 `docs/project_docs/开发文档.md`。

## 7. 实验设计与结果

### 7.1 联合对照实验设置

每组运行 3 轮；每轮通过网站 HTTP 接口同时提交 10 个快速问答和 2 个八步骤详细分析，共 36 个任务、需要 78 次成功模型调用。模型使用本地模拟 HTTP 服务：20 RPM、最大并发 4、每次成功请求固定耗时 2 秒。D 组使用 Redis 7.2.12。

| 组别 | 配置 | 设计目的 |
|---|---|---|
| A | FIFO | 原系统基线 |
| B | 限流 + FIFO | 单独观察配额准入和重试 |
| C | 限流 + MLFQ | 在相同限流下观察反馈调度 |
| D | 限流 + MLFQ + Redis | 观察三项完整方案与 Checkpoint 开销 |

### 7.2 四组联合实验结果

| 组别 | 任务完成 | HTTP 429 / 模型请求 | 并发峰值 | 快问均值 / P50 / P95（秒） | 深析均值（秒） | 整轮平均耗时（秒） | 吞吐（任务/秒） |
|---|---:|---:|---:|---:|---:|---:|---:|
| A：FIFO | 24/36 | 60/91 | 4 | 5.373 / 5.425 / 5.454 | 27.488 | 12.732 | 0.6283 |
| B：限流 + FIFO | 36/36 | 0/78 | 4 | 8.568 / 6.710 / 20.150 | 67.643 | 68.592 | 0.1749 |
| C：限流 + MLFQ | 36/36 | 0/78 | 4 | 8.574 / 6.713 / 20.192 | 66.554 | 70.635 | 0.1699 |
| D：三项完整方案 | 36/36 | 0/78 | 4 | 8.578 / 6.833 / 20.221 | 66.638 | 70.769 | 0.1696 |

解释：

- **限流 A→B。** 完成任务从 24/36 升到 36/36，HTTP 429 从 60/91 降为 0/78。A 的分母是 91，因为失败、重试和提前终止共同改变了实际尝试数；B/C/D 没有重试，因此 78 次实际请求正好等于完成全部工作所需的调用数。B 的快问时间高于 A，因为 A 的失败任务更早结束，延迟只统计成功任务的子集，不能把 A 的短耗时当作限流负面结论。
- **MLFQ B→C。** 同时提交时快问均值几乎不变、略有增加，说明当两组请求同时进入且最先到达的多为快问时，MLFQ 没有明显收益。
- **Checkpoint C→D。** 正常运行吞吐从 0.1699 降至 0.1696，变化约 -0.18%，说明步骤落盘没有造成数量级开销。

![四组联合实验完成率与 HTTP 429](https://raw.githubusercontent.com/liuyingchi-nju/AIOS/main/projects/paper_analysis/tests/docs/figures/joint-outcomes.png)

### 7.3 MLFQ 适用场景：深度分析先到

为验证长任务已经排队时 MLFQ 是否有效，补充实验先提交 2 个详细分析，4.8 秒后再提交 10 个快速问答；比较 B（限流 + FIFO）和 C（限流 + MLFQ），各跑 3 轮：

| 指标 | B：限流 + FIFO | C：限流 + MLFQ | 相对变化 |
|---|---:|---:|---:|
| 完成任务 | 36/36 | 36/36 | 相同 |
| HTTP 429 | 0/78 | 0/78 | 相同 |
| 快问端到端均值 | 19.896 秒 | 16.920 秒 | **-14.96%** |
| 快问 P95 | 33.416 秒 | 30.331 秒 | **-9.23%** |
| 快问提交到首次模型到达均值 | 17.788 秒 | 14.783 秒 | 减少 3.005 秒 |
| 详细分析均值 | 67.579 秒 | 66.683 秒 | 本次未明显恶化 |
| 吞吐 | 0.1751 任务/秒 | 0.1747 任务/秒 | **-0.23%** |

均值从 19.896 降到 16.920，绝对减少 2.976 秒，相对减少 `2.976 / 19.896 = 14.96%`。P95 表示 95% 成功快问不超过该值，对 30 个快问样本取最近秩第 29 个值，反映长尾体验。三轮中，FIFO 在快问到达后的下一个模型请求均属于详细分析，MLFQ 则优先选择 Q0 快问，提供了因果证据。

该结果只说明 MLFQ 在“长任务已有等待步骤、短任务后到”时有效，不代表所有负载都缩短延迟。它不增加总容量，因此吞吐基本不变。

### 7.4 Checkpoint 恢复与开销

故障注入在第 5 步完整写入 Redis 后、第 6 步响应前强制结束 AIOS，Redis 和模拟模型保持运行：

- 重启后 8.728 秒重新发出第 6 步，低于 30 秒目标；
- 第 1～5 步没有重复请求；
- 已提交步骤丢失数为 0；
- 最终报告仍包含完整八节。

在均匀负载的专门 C/D 开销实验中，每组 3 轮，每轮 10 个快问和 2 个深析，共 78 次模型请求：

| 指标 | C：关闭 Checkpoint | D：启用 Checkpoint |
|---|---:|---:|
| 完成任务 | 36/36 | 36/36 |
| HTTP 429 | 0/78 | 0/78 |
| 有效吞吐 | 0.1702 任务/秒 | 0.1700 任务/秒 |
| 正常吞吐变化 | — | **-0.09%** |

D 组 48 个深析步骤的写入开销：

| 写入阶段 | 均值 | P95 |
|---|---:|---:|
| 写步骤意图 | 0.495 ms | 0.786 ms |
| 提交结果事务 | 1.021 ms | 2.429 ms |
| 同一步两次写入合计 | 1.515 ms | 2.997 ms |

联合实验 C→D 的吞吐变化为 -0.18%，均匀负载专项为 -0.09%，两者属于不同负载与轮次，均远低于 10% 的开销上限。

![Checkpoint 恢复时间轴](https://raw.githubusercontent.com/liuyingchi-nju/AIOS/main/projects/paper_analysis/tests/docs/figures/checkpoint-recovery.png)

## 8. 工程完整度与代码索引

| 内容 | 主要文件 |
|---|---|
| 网站入口与系统装配 | `runtime/launch.py`、`projects/paper_analysis/site.py` |
| 任务、上传、并行、SSE、恢复 | `projects/paper_analysis/web_tasks.py` |
| 前端页面与样式 | `projects/paper_analysis/web/index.html`、`app.js`、`styles.css` |
| 配额限流器 | `aios/llm_core/rate_limiter.py` |
| 配额派发与 429 重试 | `aios/scheduler/quota_dispatch.py`、`aios/llm_core/retry_policy.py` |
| MLFQ 调度 | `aios/scheduler/mlfq_scheduler.py`、`aios/hooks/modules/scheduler.py` |
| 模型适配与流式调用 | `aios/llm_core/adapter.py`、`aios/context/simple_context.py` |
| Checkpoint 协议与 Redis | `aios/checkpoint/manager.py`、`integration.py`、`aios/syscall/syscall.py` |
| 多 Key 代理 | `runtime/llm_key_proxy.py`、`runtime/llm_key_proxy.example.yaml` |
| 测试 | `tests/test_mlfq_*.py`、`tests/test_checkpoint.py`、`tests/modules/llm/test_rate_limiter.py` 等 |
| 实验与模拟模型 | `projects/paper_analysis/benchmarks/` |
| 实验汇总与图表 | `projects/paper_analysis/tests/docs/` |

## 9. 局限性与严谨性说明

1. 实验采用本地模拟模型、固定延迟且每组 3 轮，结论用于验证机制，不能直接外推到所有公网模型服务。
2. MLFQ 收益依赖到达顺序；时间片降级依赖上下文管理器中断或执行器返回未完成，实验指标主要覆盖 LLMSyscall。
3. Checkpoint 当前支持论文分析的显式步骤和连续完成前缀；流式 token 不作为恢复状态，提交前崩溃会重做整个章节。
4. 参数指纹和 `seen` 仅提供重复识别基础，尚未在通用 syscall 守卫中自动短路；不可查证的外部副作用仍需幂等键或人工确认。
5. Key 池采用概率性 `simple-shuffle`，不保证并发请求严格使用不同 Key；当前令牌桶和任务状态主要面向单 AIOS 进程。
6. 论文文本超过 30,000 字符会截断；MLFQ 不增加总容量，只改变有限执行机会的分配顺序。

## 10. 总结

项目完成了从用户功能到运行时机制再到实验验证的闭环：

- 网站提供论文上传、快速问答、八步骤并行详细分析、历史追问、文件预览和中断恢复；
- 令牌桶把共享 API 的突发超额从“直接失败”转化为“本地等待后完成”，联合实验完成任务率由 24/36 提升到 36/36；
- MLFQ 在深度分析先排队的场景下，将快速问答均值相对降低 14.96%、P95 相对降低 9.23%，且保持 36/36 完成和几乎不变的总吞吐；
- Redis Checkpoint 在 8.728 秒内恢复中断任务，已提交步骤丢失为 0，均匀负载下正常吞吐仅变化约 -0.09%；
- Key 池代理提供了跨提供商、多上游 Key 的统一配置和故障切换结构。

项目的主要价值在于把操作系统课程中的**准入控制、反馈调度和持久化恢复**落到了真实的 AI Agent 运行时与可用网站中，并对每项机制给出可复现实验、适用条件和边界说明。
