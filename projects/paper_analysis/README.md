# 论文分析应用与实验

应用提供论文上传、快速问答、八步深度分析和断点恢复。AIOS 启动时挂载网站与任务接口。项目的所有命令均在仓库根目录执行。

- [工作总览与实验图表](docs/contribution-overview.md)
- [网站基线与模拟模型启动](docs/rate_limit_baseline.md)
- [联合实验与复现命令](docs/joint_experiment.md)
- [反馈调度与检查点设计](docs/feedback-scheduling-and-checkpoint.md)
- [限流专项结果](docs/rate-limit-results.md)
- [联合实验结果](docs/joint-results.md)
- [MLFQ 错峰对照结果](docs/mlfq-overlap-results.md)
- [进程内模块模拟报告](docs/experiment-report.md)

本地运行的实验输出位于 `projects/paper_analysis/results/`，由仓库的忽略规则管理。已有实验清单保存的是运行当时的源码相对路径与摘要。
