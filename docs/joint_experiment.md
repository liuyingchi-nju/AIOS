# AIOS 三项改进联合实验

在 AIOS 根目录，用已安装项目依赖的 Python 运行。脚本复用限流专项的
`WORKLOADS["mixed"]`。每组提交 10 个快速问答和 2 个八步深度分析，
模型服务固定 20 RPM、并发上限 4、每次成功调用耗时 2 秒。每次运行
使用独立的源码副本、任务存储和本地模型进程。

| 组别 | API 限流 | 调度 | Redis Checkpoint |
|---|---|---|---|
| A | 关闭 | FIFO | 关闭 |
| B | 开启 | FIFO | 关闭 |
| C | 开启 | MLFQ | 关闭 |
| D | 开启 | MLFQ | 开启 |

合入后复制 `scripts/joint_contract.example.yaml`，对齐实际配置路径、
Redis 键格式和恢复入口。当前示例中的字段名是拟定接口。运行时证据端点
需要返回下列结构，其中 `scheduler` 使用 `fifo` 或 `mlfq`，另外两个字段
是布尔值。脚本检查每一组的实际启用状态并保存响应。

```json
{"rate_limit": true, "scheduler": "mlfq", "checkpoint": true}
```

Redis 证据使用 `GET` 读取按原任务 ID 查询的 JSON，提交步数应为从 1
开始计数的整数。自动恢复时保持 `resume_endpoint: null`。显式恢复时填写
支持 POST 和 `{task_id}` 的路径。若部署使用 Redis Hash 或其他状态格式，
对齐 `Integration.checkpoint()` 和 `Integration.completed_step()` 即可。
使用专供实验的 Redis 实例或逻辑库，以免恢复其他任务。恢复实验需要
支持进程组信号的 POSIX 环境。

```bash
AIOS_BENCHMARK_REDIS_URL=redis://127.0.0.1:6379/15 \
  python -m scripts.run_joint_suite --rounds 3 --contract /path/to/joint-contract.yaml \
  --output results/joint-experiment
```

恢复实验使用单独的深度任务。模拟模型识别八步提示词并暂停第一次第 6
步的响应。脚本读取 Redis 确认第 5 步已提交后，强制终止此次启动的 AIOS
进程组。模拟模型和 Redis 在此期间持续运行。重启同一个实验副本后，
检查原任务 ID、首个模型请求的步号、后续 HTTP 调用及最终结果。通过条件
为首个请求是第 6 步，第 1–5 步均未重发，第 6–8 步各成功一次，最终报告
有八节且保留前五步的原始答案。允许第 6 步的未提交请求或 HTTP 429 被重试。报告记录从发出
终止信号到第 6 步重新到达模型端的时间。

输出包括源码摘要和负载配置、每轮任务及模型原始记录、功能生效回执、
进程日志、重启前快照及重启后请求轨迹。汇总按组提供完成率、429 比例、
并发峰值、任务吞吐量和成功任务的平均及 P95 耗时。运行中断时也会保存
已完成轮次及错误。

现有仓库可以验证联合脚本的 A/B 路径。

```bash
python -m scripts.run_joint_suite --baseline-only --rounds 1 \
  --output results/joint-ab-smoke
```
