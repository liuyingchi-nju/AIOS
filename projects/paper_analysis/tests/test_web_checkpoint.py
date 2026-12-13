from concurrent.futures import ThreadPoolExecutor

from fastapi import HTTPException

from aios.checkpoint.manager import CheckpointManager, CheckpointStore
from projects.paper_analysis.web_tasks import WebTaskStore


def test_resume_claim_preserves_completed_answers_and_is_exclusive(tmp_path):
    checkpoint = CheckpointManager(CheckpointStore(host="127.0.0.1", port=1))
    storage_path = tmp_path / "tasks.json"
    first = WebTaskStore(storage_path=storage_path, checkpoint=checkpoint)
    task_id = first.create("deep", "question", "paper", None)["id"]
    answers = [f"answer {step} " * 100 for step in range(1, 6)]
    for index, answer in enumerate(answers, start=1):
        intent = checkpoint.begin_step(task_id, index, "LLM", "chat", {"index": index})
        checkpoint.commit_step(task_id, intent, answer)
    checkpoint.begin_step(task_id, 6, "LLM", "chat", {"index": 6})
    first.update(task_id, status="running")

    after_restart = WebTaskStore(storage_path=storage_path, checkpoint=checkpoint)
    assert after_restart.get(task_id)["status"] == "interrupted"

    def try_claim():
        try:
            task, restored = after_restart.claim_resume(task_id)
        except HTTPException as error:
            return error.status_code
        assert task["id"] == task_id
        assert restored == answers
        return 202

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(lambda _: try_claim(), range(2))) == [202, 409]
