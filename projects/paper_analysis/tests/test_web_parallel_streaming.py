import time
from pathlib import Path
from unittest.mock import patch

from projects.paper_analysis.web_tasks import WebTaskStore, _process_task


def test_deep_steps_run_in_parallel_and_keep_result_order(tmp_path: Path):
    store = WebTaskStore(storage_path=tmp_path / "tasks.json")
    task = store.create(
        "deep",
        "请分析这篇论文",
        "论文正文",
        "paper.pdf",
    )

    def fake_run_llm(
        _execute_request,
        prompt,
        _mode,
        stream_callback=None,
    ):
        instruction = prompt.split("当前分析任务：", 1)[1]
        stream_callback(f"流式-{instruction[:4]}")
        time.sleep(0.2)
        return f"结果-{instruction[:8]}"

    started = time.perf_counter()
    with patch(
        "projects.paper_analysis.web_tasks._run_llm",
        side_effect=fake_run_llm,
    ):
        _process_task(
            store,
            lambda *_args: None,
            task["id"],
            "deep",
            "论文正文",
            "请分析这篇论文",
            [],
        )
    elapsed = time.perf_counter() - started

    completed = store.get(task["id"])
    assert completed["status"] == "completed"
    assert completed["completed_sections"] == 8
    assert elapsed < 1.2

    headings = [
        "摘要与研究问题",
        "主要贡献",
        "方法设计",
        "实验设置",
        "结果分析",
        "局限与风险",
        "复现与验证",
        "综合结论",
    ]
    positions = [
        completed["result"].find(f"## {heading}")
        for heading in headings
    ]
    assert all(position >= 0 for position in positions)
    assert positions == sorted(positions)
    assert all(
        section["status"] == "done"
        for section in completed["partial_sections"]
    )
