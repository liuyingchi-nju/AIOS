import asyncio
import io
import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from fastapi import APIRouter, BackgroundTasks, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from pypdf import PdfReader

from cerebrum.llm.apis import LLMQuery

from aios.checkpoint.integration import checkpoint_at_workflow_boundary
from aios.checkpoint.manager import CheckpointManager


MAX_UPLOAD_BYTES = 20 * 1024 * 1024
MAX_PAPER_CHARS = 30_000
DEEP_ANALYSIS_MAX_WORKERS = 8
UPLOAD_DIR = Path(__file__).resolve().parents[2] / "proc" / "paper_uploads"


def _file_mime(filename: str | None) -> str:
    suffix = Path(filename or "").suffix.lower()
    if suffix == ".pdf":
        return "application/pdf"
    if suffix in {".txt", ".md"}:
        return "text/plain"
    return "application/octet-stream"


def _save_upload(task_id: str, filename: str, content: bytes) -> tuple[str, str]:
    suffix = Path(filename).suffix.lower()
    if suffix not in {".pdf", ".txt", ".md"}:
        raise ValueError("仅支持 PDF、TXT 或 MD 文件")
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    stored_name = f"{task_id}{suffix}"
    (UPLOAD_DIR / stored_name).write_bytes(content)
    return stored_name, _file_mime(filename)


def _remove_upload(stored_file: str | None) -> None:
    if not stored_file:
        return
    path = UPLOAD_DIR / Path(stored_file).name
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _public_task(task: dict[str, Any]) -> dict[str, Any]:
    data = dict(task)
    data.pop("paper_text", None)
    data["file_url"] = (
        f"/api/tasks/{data['id']}/file" if data.get("stored_file") else None
    )
    return data


class WebTaskStore:
    def __init__(
        self,
        max_tasks: int = 50,
        storage_path: str | Path | None = None,
        checkpoint: CheckpointManager | None = None,
    ):
        self._tasks: dict[str, dict[str, Any]] = {}
        self._order: list[str] = []
        self._lock = threading.RLock()
        self._max_tasks = max_tasks
        self.checkpoint = checkpoint if checkpoint and checkpoint.enabled else None
        self._storage_path = (
            Path(storage_path)
            if storage_path is not None
            else Path(__file__).resolve().parents[2] / "proc" / "web_tasks.json"
        )
        self._load()

    def _load(self):
        if not self._storage_path.exists():
            return
        try:
            data = json.loads(self._storage_path.read_text(encoding="utf-8"))
            tasks = data.get("tasks", {})
            order = data.get("order", [])
            if not isinstance(tasks, dict) or not isinstance(order, list):
                return
            self._tasks = {
                str(task_id): task
                for task_id, task in tasks.items()
                if isinstance(task, dict)
            }
            self._order = [
                str(task_id) for task_id in order if str(task_id) in self._tasks
            ][-self._max_tasks :]
            self._tasks = {
                task_id: self._tasks[task_id] for task_id in self._order
            }
            interrupted = []
            for task_id, task in self._tasks.items():
                if task.get("status") in {"queued", "running"}:
                    task.update(
                        {
                            "status": "failed",
                            "progress": 100,
                            "current_step": "中断",
                            "message": "服务重启导致任务中断，请重新提交。",
                            "error": "服务重启导致任务中断。",
                            "updated_at": datetime.now(timezone.utc).isoformat(),
                        }
                    )
                    if self.checkpoint and task.get("checkpoint"):
                        task.update(status="interrupted", message="任务已中断，可尝试恢复。",
                                    error="")
                    interrupted.append(task_id)
            if interrupted:
                self._save_locked()
        except (OSError, ValueError, TypeError):
            self._tasks = {}
            self._order = []

    def _save_locked(self):
        self._storage_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self._storage_path.with_suffix(".tmp")
        temp_path.write_text(
            json.dumps(
                {"tasks": self._tasks, "order": self._order},
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        temp_path.replace(self._storage_path)

    def create(
        self,
        mode: str,
        question: str,
        paper_text: str,
        filename: str | None,
        parent_task_id: str | None = None,
        history: list[dict[str, str]] | None = None,
        stored_file: str | None = None,
        file_mime: str | None = None,
    ):
        task_id = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc).isoformat()
        task = {
            "id": task_id,
            "mode": mode,
            "title": "深度分析" if mode == "deep" else "快速问答",
            "question": question,
            "filename": filename,
            "stored_file": stored_file,
            "file_mime": file_mime,
            "paper_text": paper_text,
            "parent_id": parent_task_id,
            "history": (history or [])[-6:],
            "checkpoint": bool(self.checkpoint and mode == "deep"),
            "status": "queued",
            "progress": 5,
            "current_step": "排队",
            "message": "任务正在等待执行。",
            "result": "",
            "error": "",
            "partial_sections": [],
            "completed_sections": 0,
            "event_version": 0,
            "created_at": now,
            "updated_at": now,
        }
        with self._lock:
            self._tasks[task_id] = task
            self._order.append(task_id)
            while len(self._order) > self._max_tasks:
                oldest = self._order.pop(0)
                expired = self._tasks.pop(oldest, None)
                if expired:
                    _remove_upload(expired.get("stored_file"))
            self._save_locked()
        return task

    def claim_resume(self, task_id: str):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise HTTPException(status_code=404, detail="任务不存在")
            if self.checkpoint is None or task["status"] != "interrupted" or not task.get("checkpoint"):
                raise HTTPException(status_code=409, detail="该任务当前无法恢复")
            try:
                records = self.checkpoint.recover(task_id)["completed"]
            except RuntimeError as exc:
                raise HTTPException(status_code=503, detail="无法读取 Redis 检查点") from exc
            answers = {record.step_idx: record.result for record in records
                       if isinstance(record.result, str)}
            if not answers or sorted(answers) != list(range(1, len(answers) + 1)) or len(answers) > 8:
                raise HTTPException(status_code=409, detail="没有连续有效的检查点")
            self.update(task_id, status="queued", error="", message="任务正在等待恢复。")
            return dict(task), [answers[index] for index in sorted(answers)]

    def update(self, task_id: str, **changes):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            task.update(changes)
            task["event_version"] = int(task.get("event_version", 0)) + 1
            task["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._save_locked()

    def prepare_sections(
        self,
        task_id: str,
        titles: list[str],
        restored_answers: list[str] | None = None,
    ):
        restored = list(restored_answers or ())
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            sections = []
            for index, title in enumerate(titles):
                content = restored[index] if index < len(restored) else ""
                sections.append(
                    {
                        "index": index,
                        "title": title,
                        "status": "done" if content else "pending",
                        "content": content,
                        "error": "",
                    }
                )
            completed = sum(1 for section in sections if section["status"] == "done")
            task["partial_sections"] = sections
            task["completed_sections"] = completed
            task["event_version"] = int(task.get("event_version", 0)) + 1
            self._save_locked()

    def start_section(self, task_id: str, index: int):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            sections = task.get("partial_sections", [])
            if 0 <= index < len(sections):
                sections[index]["status"] = "running"
                task["event_version"] = int(task.get("event_version", 0)) + 1

    def append_section(self, task_id: str, index: int, delta: str):
        if not delta:
            return
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            sections = task.get("partial_sections", [])
            if 0 <= index < len(sections):
                section = sections[index]
                section["status"] = "running"
                section["content"] = str(section.get("content", "")) + delta
                task["event_version"] = int(task.get("event_version", 0)) + 1

    def complete_section(self, task_id: str, index: int, content: str):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            sections = task.get("partial_sections", [])
            if not (0 <= index < len(sections)):
                return
            sections[index].update(status="done", content=content, error="")
            completed = sum(1 for section in sections if section["status"] == "done")
            task["completed_sections"] = completed
            task["progress"] = 15 + int(75 * completed / max(1, len(sections)))
            task["current_step"] = "并行分析"
            task["message"] = f"已完成 {completed}/{len(sections)} 个分析步骤"
            task["event_version"] = int(task.get("event_version", 0)) + 1
            self._save_locked()

    def fail_section(self, task_id: str, index: int, error: str):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return
            sections = task.get("partial_sections", [])
            if 0 <= index < len(sections):
                sections[index].update(status="failed", error=str(error))
                task["event_version"] = int(task.get("event_version", 0)) + 1
                self._save_locked()

    def get(self, task_id: str, include_private: bool = False):
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return None
            data = dict(task)
            data["partial_sections"] = [
                dict(section)
                for section in task.get("partial_sections", [])
            ]
            data["history"] = list(task.get("history", []))
        if not include_private:
            return _public_task(data)
        return data

    def list(self, limit: int = 20):
        with self._lock:
            ids = list(reversed(self._order))[:limit]
            tasks = []
            for task_id in ids:
                task = self._tasks.get(task_id)
                if task is None:
                    continue
                tasks.append(_public_task(task))
            return tasks


def _extract_text(filename: str | None, content: bytes) -> str:
    lower_name = (filename or "").lower()
    if lower_name.endswith(".pdf") or content.startswith(b"%PDF"):
        reader = PdfReader(io.BytesIO(content))
        pages = [page.extract_text() or "" for page in reader.pages]
        return "\n".join(pages).strip()
    try:
        return content.decode("utf-8").strip()
    except UnicodeDecodeError:
        return content.decode("gb18030").strip()


def _response_text(result: Any) -> str:
    response = result.get("response") if isinstance(result, dict) else result
    if response is None:
        raise RuntimeError("模型没有返回结果。")
    status_code = getattr(response, "status_code", 200)
    error = getattr(response, "error", None)
    if error or (isinstance(status_code, int) and status_code >= 400):
        raise RuntimeError(str(error or f"模型调用失败，状态码 {status_code}"))
    message = getattr(response, "response_message", None)
    if message is not None:
        return str(message)
    return str(response)


def _run_llm(
    execute_request: Callable,
    prompt: str,
    mode: str,
    stream_callback: Callable[[str], Any] | None = None,
) -> str:
    output_budget = 10_000 if mode == "quick" else 1_000
    query = LLMQuery(
        messages=[
            {
                "role": "system",
                "content": (
                    "你是论文分析助手。只依据用户提供的论文文本回答；"
                    "信息不足时明确指出，不编造实验结果或引用。"
                ),
            },
            {"role": "user", "content": prompt},
        ],
        action_type="chat",
        message_return_type="text",
        max_new_tokens=output_budget,
    )
    if mode == "deep":
        # Cerebrum requires an integer during validation. Clearing it after
        # construction tells the adapter to omit max_tokens from the request.
        query.max_new_tokens = None
    if stream_callback is not None:
        query._stream_callback = stream_callback
    with checkpoint_at_workflow_boundary():
        return _response_text(execute_request(f"paper_web_{mode}", query))


def _process_task(
    store: WebTaskStore,
    execute_request: Callable,
    task_id: str,
    mode: str,
    paper_text: str,
    question: str,
    history: list[dict[str, str]],
    restored_answers: list[str] | None = None,
):
    try:
        paper_text = paper_text[:MAX_PAPER_CHARS]
        store.update(
            task_id,
            status="running",
            progress=15,
            current_step="准备论文上下文",
            message="AIOS 正在准备论文内容。",
        )

        history_text = ""
        if history:
            history_parts = []
            for turn in history:
                history_parts.append(
                    f"前序问题：{turn.get('question', '')}\n"
                    f"前序回答：{str(turn.get('result', ''))[:4000]}"
                )
            history_text = "\n\n前序对话：\n" + "\n\n".join(history_parts)

        context = (
            f"论文文本：\n{paper_text}"
            f"{history_text}\n\n用户当前问题：\n{question}"
        )
        if mode == "quick":
            store.prepare_sections(task_id, ["回答"], [])
            store.start_section(task_id, 0)
            store.update(
                task_id,
                progress=55,
                current_step="生成回答",
                message="模型正在回答问题。",
            )
            answer = _run_llm(
                execute_request,
                context,
                mode,
                stream_callback=lambda delta: store.append_section(
                    task_id, 0, delta
                ),
            )
            store.complete_section(task_id, 0, answer)
        else:
            steps = [
                ("摘要与研究问题", "概括论文的研究问题、核心观点和主要结论。"),
                ("主要贡献", "列出论文的主要贡献，并说明相对已有工作的差异。"),
                ("方法设计", "解释论文的方法、关键假设和执行流程。"),
                ("实验设置", "整理数据集、基线、指标和实验设置。"),
                ("结果分析", "总结主要实验结果，并区分作者结论与证据。"),
                ("局限与风险", "分析论文的局限、适用边界和潜在风险。"),
                ("复现与验证", "提出验证论文结论或复现实验时需要关注的关键点。"),
                ("综合结论", "结合以上内容，对论文价值给出简明、审慎的总结。"),
            ]
            answers = list(restored_answers or ())
            manager = store.checkpoint

            store.prepare_sections(
                task_id,
                [title for title, _ in steps],
                answers,
            )

            def run_step(index: int, title: str, instruction: str) -> str:
                store.start_section(task_id, index)
                prompt = f"{context}\n\n当前分析任务：{instruction}"
                record = None
                if manager:
                    record = manager.begin_step(task_id, index + 1, "LLM", title, prompt)
                try:
                    answer = _run_llm(
                        execute_request,
                        prompt,
                        mode,
                        stream_callback=lambda delta: store.append_section(
                            task_id, index, delta
                        ),
                    )
                    if manager:
                        manager.commit_step(task_id, record, answer)
                    store.complete_section(task_id, index, answer)
                    return answer
                except Exception as exc:
                    store.fail_section(task_id, index, str(exc))
                    raise

            pending = list(range(len(answers), len(steps)))
            if pending:
                store.update(
                    task_id,
                    progress=15 + int(75 * len(answers) / len(steps)),
                    current_step="深度分析",
                    message=f"正在执行深度分析",
                )
                errors = []
                max_workers = min(DEEP_ANALYSIS_MAX_WORKERS, len(pending))
                with ThreadPoolExecutor(
                    max_workers=max_workers,
                    thread_name_prefix=f"PaperDeep-{task_id}",
                ) as pool:
                    futures = {
                        pool.submit(
                            run_step,
                            index,
                            steps[index][0],
                            steps[index][1],
                        ): index
                        for index in pending
                    }
                    for future in as_completed(futures):
                        index = futures[future]
                        try:
                            answer = future.result()
                            while len(answers) <= index:
                                answers.append("")
                            answers[index] = answer
                        except Exception as exc:
                            errors.append((index, exc))
                if errors:
                    failed_index, error = errors[0]
                    raise RuntimeError(
                        f"步骤“{steps[failed_index][0]}”执行失败：{error}"
                    ) from error
            answer = "\n\n".join(
                f"## {title}\n{answer}" for (title, _), answer in zip(steps, answers)
            )

        store.update(
            task_id,
            status="completed",
            progress=100,
            current_step="完成",
            message="分析已完成。",
            result=answer,
        )
    except Exception as exc:
        store.update(
            task_id,
            status="failed",
            progress=100,
            current_step="失败",
            message="任务执行失败。",
            error=str(exc),
        )


def create_task_router(execute_request: Callable, checkpoint=None) -> APIRouter:
    router = APIRouter()
    store = WebTaskStore(checkpoint=checkpoint)

    @router.post("/tasks", status_code=202)
    async def create_task(
        background_tasks: BackgroundTasks,
        mode: str = Form(...),
        question: str = Form(...),
        paper_text: str | None = Form(default=None),
        file: UploadFile | None = File(default=None),
        parent_task_id: str | None = Form(default=None),
    ):
        if mode not in {"quick", "deep"}:
            raise HTTPException(status_code=400, detail="mode 必须是 quick 或 deep")
        question = question.strip()
        if not question:
            raise HTTPException(status_code=400, detail="请输入分析问题")

        extracted = (paper_text or "").strip()
        filename = None
        stored_file = None
        file_mime = None
        uploaded_content = None
        history: list[dict[str, str]] = []
        if parent_task_id:
            parent = store.get(parent_task_id, include_private=True)
            if parent is None:
                raise HTTPException(
                    status_code=404,
                    detail="上一轮任务已不可用，请重新添加论文后再提问。",
                )
            history = list(parent.get("history", []))
            history.append(
                {
                    "question": parent.get("question", ""),
                    "result": parent.get("result") or parent.get("error") or "",
                }
            )
            if not extracted:
                extracted = parent.get("paper_text", "")
                filename = parent.get("filename")
                stored_file = parent.get("stored_file")
                file_mime = parent.get("file_mime")

        if file is not None:
            content = await file.read()
            if len(content) > MAX_UPLOAD_BYTES:
                raise HTTPException(status_code=413, detail="文件不能超过 20 MB")
            filename = Path(file.filename or "paper").name
            try:
                extracted = _extract_text(filename, content) or extracted
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"无法读取论文文件：{exc}")
            uploaded_content = content

        if not extracted:
            raise HTTPException(status_code=400, detail="请上传论文文件或粘贴论文文本")

        task = store.create(
            mode,
            question,
            extracted,
            filename,
            parent_task_id=parent_task_id,
            history=history,
            stored_file=stored_file,
            file_mime=file_mime,
        )
        if uploaded_content is not None:
            try:
                stored_file, file_mime = _save_upload(
                    task["id"], filename or "paper", uploaded_content
                )
                store.update(
                    task["id"],
                    stored_file=stored_file,
                    file_mime=file_mime,
                )
            except Exception as exc:
                store.update(
                    task["id"],
                    status="failed",
                    current_step="失败",
                    message="无法保存上传文件。",
                    error=str(exc),
                )
                raise HTTPException(status_code=500, detail=f"无法保存上传文件：{exc}")
        background_tasks.add_task(
            _process_task,
            store,
            execute_request,
            task["id"],
            mode,
            extracted,
            question,
            history,
        )
        return store.get(task["id"])

    @router.get("/tasks/{task_id}/file")
    def get_task_file(task_id: str):
        task = store.get(task_id, include_private=True)
        if task is None:
            raise HTTPException(status_code=404, detail="任务不存在")
        stored_file = task.get("stored_file")
        if not stored_file:
            raise HTTPException(status_code=404, detail="该任务没有可查看的原始文件")
        path = (UPLOAD_DIR / Path(stored_file).name).resolve()
        if path.parent != UPLOAD_DIR.resolve() or not path.is_file():
            raise HTTPException(status_code=404, detail="原始文件不存在")
        filename = quote(task.get("filename") or path.name)
        return FileResponse(
            path,
            media_type=task.get("file_mime") or _file_mime(path.name),
            headers={"Content-Disposition": f"inline; filename*=UTF-8''{filename}"},
        )

    @router.post("/tasks/{task_id}/resume", status_code=202)
    def resume_task(task_id: str, background_tasks: BackgroundTasks):
        task, answers = store.claim_resume(task_id)
        background_tasks.add_task(
            _process_task, store, execute_request, task_id, task["mode"],
            task["paper_text"], task["question"], task["history"], answers,
        )
        return store.get(task_id)

    @router.get("/tasks")
    def list_tasks(limit: int = 20):
        return {"tasks": store.list(limit=max(1, min(limit, 50)))}

    @router.get("/tasks/{task_id}")
    def get_task(task_id: str):
        task = store.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail="任务不存在")
        return task

    @router.get("/tasks/{task_id}/events")
    async def stream_task_events(task_id: str):
        if store.get(task_id) is None:
            raise HTTPException(status_code=404, detail="任务不存在")

        async def events():
            last_payload = None
            while True:
                task = store.get(task_id)
                if task is None:
                    break
                payload = json.dumps(task, ensure_ascii=False)
                if payload != last_payload:
                    last_payload = payload
                    yield f"data: {payload}\n\n"
                if task.get("status") in {"completed", "failed", "interrupted"}:
                    break
                await asyncio.sleep(0.15)

        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    return router
