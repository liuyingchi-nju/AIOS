"""Local OpenAI-compatible model for the AIOS paper-analysis benchmark."""

import argparse
import json
import re
import threading
import time
from collections import deque
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


DEEP_INSTRUCTIONS = (
    "概括论文的研究问题、核心观点和主要结论。",
    "列出论文的主要贡献，并说明相对已有工作的差异。",
    "解释论文的方法、关键假设和执行流程。",
    "整理数据集、基线、指标和实验设置。",
    "总结主要实验结果，并区分作者结论与证据。",
    "分析论文的局限、适用边界和潜在风险。",
    "提出验证论文结论或复现实验时需要关注的关键点。",
    "结合以上内容，对论文价值给出简明、审慎的总结。",
)


def paper_step(prompt):
    _, marker, instruction = prompt.rpartition("当前分析任务：")
    if marker and instruction.strip() in DEEP_INSTRUCTIONS:
        return DEEP_INSTRUCTIONS.index(instruction.strip()) + 1
    return None


class Model:
    def __init__(self, rpm, concurrency, latency, injected_429=0, tpm=None, hold_step_six=False):
        self.rpm = rpm
        self.tpm = tpm
        self.admitted_tokens = 0
        self.concurrency = concurrency
        self.latency = latency
        self.injected_429 = injected_429
        self.hold_step_six = hold_step_six
        self.step_six_release = threading.Event()
        self.active = 0
        self.admitted = deque()
        self.events = []
        self.lock = threading.Lock()

    @contextmanager
    def complete(self, payload):
        prompt = " ".join(str(message.get("content", "")) for message in payload["messages"])
        # Match the adapter's conservative reservation for text benchmark requests.
        budget_payload = {
            "messages": payload["messages"],
            "tools": payload.get("tools"),
            "response_format": payload.get("response_format"),
        }
        budget = len(json.dumps(budget_payload, ensure_ascii=False).encode("utf-8")) + payload.get("max_tokens", 1000)
        marker = re.search(r"\[benchmark:([a-f0-9]+):(quick|deep):(\d+)\]", prompt)
        step = paper_step(prompt) if marker and marker[2] == "deep" else None
        with self.lock:
            now = time.monotonic()
            while self.admitted and self.admitted[0][0] <= now - 60:
                _, expired_tokens = self.admitted.popleft()
                self.admitted_tokens -= expired_tokens
            reason = None
            retry_after = None
            if self.injected_429:
                self.injected_429 -= 1
                reason = "injected"
                retry_after = 1
            elif self.active >= self.concurrency:
                reason = "concurrency"
                retry_after = 1
            elif len(self.admitted) >= self.rpm:
                reason = "rpm"
                retry_after = max(1, int(self.admitted[0][0] + 61 - now))
            elif self.tpm is not None and self.admitted_tokens + budget > self.tpm:
                reason = "tpm"
                retry_after = max(1, int(self.admitted[0][0] + 61 - now)) if self.admitted else 60
            if reason is None:
                self.admitted.append((now, budget))
                self.admitted_tokens += budget
                self.active += 1
            code = 429 if reason else 200
            event = {
                "attempt": len(self.events) + 1,
                "step": step,
                "held": code == 200 and step == 6 and self.hold_step_six,
                "received_at": time.time(),
                "arrival_monotonic": now,
                "token_budget": budget,
                "retry_after_seconds": retry_after,
                "run_id": marker[1] if marker else None,
                "mode": marker[2] if marker else None,
                "task_index": int(marker[3]) if marker else None,
                "status": code,
                "reason": reason,
                "active": self.active,
                "stream": bool(payload.get("stream")),
                "continuation": any(message.get("role") == "assistant" for message in payload["messages"]),
            }
            self.events.append(event)
            if event["held"]:
                self.hold_step_six = False

        if reason:
            body = {"error": {"message": f"Mock rate limit: {reason}", "type": "rate_limit_error"}}
            yield code, body, {"Retry-After": str(retry_after)}
            return

        try:
            if event["held"]:
                released = self.step_six_release.wait(timeout=30)
                with self.lock:
                    event["status"] = 503
                if not released:
                    yield 503, {"error": {"message": "Benchmark gate timed out"}}, {}
                    return
                # Original AIOS was stopped. Release admission without producing an answer.
                yield 503, {"error": {"message": "Benchmark discarded in-flight response"}}, {}
                return
            if not event["stream"]:
                time.sleep(self.latency)
            yield code, {
                "id": f"mock-{event['attempt']}",
                "object": "chat.completion",
                "created": int(event["received_at"]),
                "model": payload["model"],
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": f"Mock paper response {event['attempt']}."},
                    "finish_reason": "stop",
                }],
                "usage": {"prompt_tokens": 32, "completion_tokens": 8, "total_tokens": 40},
            }, {}
        finally:
            with self.lock:
                event["finished_at"] = time.time()
                self.active -= 1


class Handler(BaseHTTPRequestHandler):
    def respond(self, code, body, headers=None):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path != "/stats":
            self.respond(404, {"error": "Not found"})
            return
        model = self.server.model
        with model.lock:
            data = {
                "rpm": model.rpm,
                "tpm": model.tpm,
                "max_concurrency": model.concurrency,
                "latency_seconds": model.latency,
                "active": model.active,
                "events": [dict(event) for event in model.events],
            }
        self.respond(200, data)

    def do_POST(self):
        if self.path == "/release-step-six":
            self.server.model.step_six_release.set()
            self.respond(200, {"released": True})
            return
        if self.path != "/v1/chat/completions":
            self.respond(404, {"error": "Not found"})
            return
        try:
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if not isinstance(payload["model"], str):
                raise ValueError("Expected a model name")
            if not isinstance(payload["messages"][-1]["content"], str):
                raise ValueError("Expected text messages")
        except (ValueError, KeyError, IndexError, TypeError, AttributeError):
            self.respond(400, {"error": {"message": "Invalid chat request"}})
            return
        try:
            with self.server.model.complete(payload) as (code, body, headers):
                if code == 200 and payload.get("stream"):
                    self.respond_stream(body, payload["messages"])
                else:
                    self.respond(code, body, headers)
        except (BrokenPipeError, ConnectionResetError):
            # A scheduler time slice can close a stream before the last chunk.
            return

    def respond_stream(self, body, messages):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        chunks = [("Mock ", None), ("paper ", None), ("response.", "stop")]
        prefix = next((m["content"] for m in reversed(messages) if m.get("role") == "assistant"), "")
        if prefix.strip() == "Mock":
            chunks = chunks[1:]
        elif prefix.strip() == "Mock paper":
            chunks = chunks[2:]
        elif prefix.strip() == "Mock paper response.":
            chunks = [("", "stop")]
        for content, finish in chunks:
            time.sleep(self.server.model.latency)
            chunk = {
                "id": body["id"],
                "object": "chat.completion.chunk",
                "created": body["created"],
                "model": body["model"],
                "choices": [{"index": 0, "delta": {"content": content}, "finish_reason": finish}],
            }
            self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
            self.wfile.flush()
        self.wfile.write(b"data: [DONE]\n\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--rpm", type=int, default=20)
    parser.add_argument("--tpm", type=int)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--latency", type=float, default=2)
    parser.add_argument("--inject-429", type=int, default=0, help="Reject the first N attempts")
    parser.add_argument("--hold-step-six", action="store_true")
    args = parser.parse_args()
    if args.rpm < 1 or args.concurrency < 1 or args.inject_429 < 0 or not 0 <= args.latency < float("inf"):
        parser.error("Provide positive quotas and a finite nonnegative latency")
    if args.tpm is not None and args.tpm < 1:
        parser.error("TPM must be positive")
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.model = Model(args.rpm, args.concurrency, args.latency, args.inject_429, args.tpm, args.hold_step_six)
        print(f"Mock model API listening at http://127.0.0.1:{args.port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
