# 论文分析网站 A 组基线

使用 Python 3.11 和仓库的 `requirements.txt`。在隔离的项目副本中创建
`aios/config/config.yaml`，参照模板保留其他配置，将 `llms.models` 替换为下面
的单个模型。保持 `use_context_manager: false` 使用 FIFO。实验只需要模型调用，
可以设 `storage.use_vector_db: false` 并关闭记忆自动注入和提取。

```yaml
llms:
  models:
    - name: mock-paper
      backend: vllm
      hostname: http://127.0.0.1:18081/v1
  router:
    strategy: sequential
  use_context_manager: false
```

在项目根目录分别启动两个服务。

```bash
python -m projects.paper_analysis.benchmarks.mock_model_api --rpm 20 --concurrency 4 --latency 2
python -m uvicorn runtime.launch:app --host 127.0.0.1 --port 18080
```

提交一个快速问答和一个深度分析，确认深度分析完成且结果有八节。

```bash
python -m projects.paper_analysis.benchmarks.benchmark_rate_limit --quick 1 --deep 1 --output projects/paper_analysis/results/smoke.json
```

重启模拟服务清空配额和请求日志，再执行默认的 10 快问加 2 深度分析。

```bash
python -m projects.paper_analysis.benchmarks.benchmark_rate_limit --output projects/paper_analysis/results/baseline-a.json
```

模拟服务对准入请求使用 60 秒滚动窗口，并限制同时执行的请求数。拒绝的请求记入
429 计数，不占模拟服务的 RPM 额度。峰值并发指服务端已准入且正在处理的请求数。
成功率是完成任务数除以提交数。任务耗时从提交前到首次轮询读到终态，包含轮询误差。
API 尝试来自模拟服务端，包含客户端自动重试。A 组测到的 429 是服务商 HTTP
响应，与网站提交任务时的 HTTP 状态分开。JSON 保存每个任务和每次模型尝试，
可按原因统计 RPM 和并发产生的拒绝。
