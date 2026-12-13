# AIOS 三项改进联合实验

在 AIOS 根目录，用已安装项目依赖的 Python 运行。每轮复用限流专项的
`WORKLOADS["mixed"]`，提交 10 个快速问答和 2 个八步深度分析。模拟模型
的配额为 20 RPM、并发上限 4、每次成功调用耗时 2 秒。每组使用独立的
源码副本和任务存储，组别顺序按轮次轮转。

| 组别 | API 限流 | 调度 | Redis Checkpoint |
|---|---|---|---|
| A | 关闭 | FIFO | 关闭 |
| B | 开启 | FIFO | 关闭 |
| C | 开启 | MLFQ | 关闭 |
| D | 开启 | MLFQ | 开启 |

准备一个实验专用 Redis 实例或逻辑库。断点实验使用 POSIX 进程组信号。

```bash
AIOS_BENCHMARK_REDIS_URL=redis://127.0.0.1:6379/15 \
  python -m projects.paper_analysis.benchmarks.run_joint_suite --rounds 3 --output projects/paper_analysis/results/joint-experiment
```

脚本启动后读取 `/api/experiment/features`，核对每组实际启用的配置。
每轮保存网站任务、模型 API 请求、启动和结束时的功能回执、进程日志。
C/D 的结束回执还包含 MLFQ 的各队列派发次数、老化次数和时间片降级次数。
快速问答进入 Q0，深度分析的模型调用进入 Q2。待派发请求继续遵守
同一配额组的令牌和并发限制。固定负载使用非流式模型调用，因此可比较
入队分类、派发与老化。本实验的 P95 是成功任务的端到端耗时。

Redis 以网站任务 ID 保存每一步。步骤成功后，运行时用 Redis 事务写入
完整回答、完成记录和去重指纹。恢复实验在读到 Redis 的第 5 步后，等第 6 步
到达模拟模型并挂起，再向 AIOS 进程组发出 SIGKILL。Redis 和模拟模型持续
运行。脚本重启 AIOS，通过 `POST /api/tasks/{task_id}/resume` 恢复原任务。
用户也可以点击任务详情中的「从检查点继续」。通过条件包括以下各项。

- 第 6 步在 30 秒内重新到达模型。
- 第 1–5 步无重复请求，第 6–8 步各成功一次。
- 原任务最终完成，报告含八节，并保留前五步的原始答案。

第 6 步在崩溃时没有已提交结果，恢复时可以重发这次模型调用。此用例
验证的是 AIOS 进程重启，运行时和任务文件应使用同一个目录。启动时若
显式启用检查点，Redis 必须可连接。

总表报告任务完成率、429 比例、并发峰值、吞吐量和成功任务的平均及 P95 耗时。
A/B 用于查看限流效果，B/C 用于查看调度变化，C/D 用于观察开启检查点时的开销。
中断时脚本会记录已完成的轮次和错误。仅运行 A/B 时可指定 `--baseline-only`。

本地限流窗口额外保留 0.25 秒以吸收派发和模拟模型收到请求之间的时间差，
此值可通过每个配额组的 `window_slack_seconds` 调整。

## MLFQ 补充对照

每轮先提交两个八步深度分析，再于 4.8 秒后提交 10 个快速问答。B、C
使用独立的 AIOS 进程、模拟模型和相同配额，按轮次交换端口。结果只用于
解释这一到达顺序下的调度效果。

```bash
python -m projects.paper_analysis.benchmarks.run_mlfq_overlap --rounds 3 --output projects/paper_analysis/results/mlfq-overlap
```

原始数据和三轮汇总见 [MLFQ 补充实验](mlfq-overlap-results.md)。
