"""Dispatch model requests after quota admission, keeping waiters off workers."""

import logging
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from queue import Empty

from cerebrum.llm.apis import LLMResponse

from aios.llm_core.rate_limiter import Rejected, Wait
from aios.llm_core.retry_policy import ModelRateLimited


logger = logging.getLogger(__name__)


@dataclass
class _Pending:
    model_idx: int
    syscall: object
    quota: tuple[str, int] | None
    deadline: float
    retry_at: float = 0.0
    wait_reasons: tuple[str, ...] = ()
    retries: int = 0
    record: object = None


def _finish(syscall, response):
    syscall.set_status("done" if response.finished else "suspend")
    syscall.set_response(response)
    syscall.set_end_time(time.time())
    syscall.event.set()


def _fail(syscall, status, message):
    _finish(syscall, LLMResponse(error=message, status_code=status, finished=True))


def _terminate(adaptor, item, status, message):
    if adaptor.context_manager is not None:
        adaptor.context_manager.clear_context(item.syscall.get_pid())
    _fail(item.syscall, status, message)


def _run(adaptor, item, permit):
    retry_at = None
    try:
        _, response = adaptor.execute_llm_syscall(item.model_idx, item.syscall)
    except ModelRateLimited as error:
        policy = adaptor.retry_policy
        retry_at = time.monotonic() + policy.delay(error.headers, item.retries)
        if item.retries < policy.max_retries and retry_at < item.deadline:
            item.retries += 1
            item.retry_at = retry_at
            logger.info(
                "LLM syscall %s received HTTP 429, deferring retry %s",
                item.syscall.get_pid(), item.retries,
            )
            return item
        response = LLMResponse(error="Model API rate limit retry budget exhausted", status_code=429, finished=True)
    except Exception:
        logger.exception("LLM worker failed")
        response = LLMResponse(error="LLM worker failed", status_code=500, finished=True)
    finally:
        if permit is not None:
            adaptor.rate_limiter.release(permit, retry_at=retry_at)

    if not response.finished:
        item.quota = adaptor.quota_request(item.model_idx, item.syscall)
        item.retry_at = 0.0
        if item.record is not None:
            item.record.slices_used += 1
        return item
    if adaptor.context_manager is not None:
        adaptor.context_manager.clear_context(item.syscall.get_pid())
    _finish(item.syscall, response)
    return None


def _enqueue(adaptor, pending, syscall, time_slice):
    try:
        for model_idx, calls in adaptor.route_llm_syscalls([syscall]).items():
            for call in calls:
                quota = adaptor.quota_request(model_idx, call)
                if time_slice is not None:
                    call.set_time_limit(time_slice)
                pending.append(_Pending(
                    model_idx, call, quota, time.monotonic() + adaptor.wait_timeout_seconds,
                ))
    except (ValueError, TypeError):
        logger.exception("Invalid LLM admission request")
        _fail(syscall, 400, "Invalid model request or token budget")
    except Exception:
        logger.exception("LLM routing failed")
        _fail(syscall, 500, "LLM routing failed")


def _try_dispatch(adaptor, item, pool, running, blocked_groups, *, time_slice=None):
    now = time.monotonic()
    if now >= item.deadline:
        status = 429 if item.retries else 503
        _terminate(adaptor, item, status, "Timed out waiting for model quota or an execution slot")
        return "discard"
    group = item.quota[0] if item.quota is not None else None
    if len(running) >= adaptor.max_batch_workers or group in blocked_groups or now < item.retry_at:
        return "wait"
    permit = None
    if item.quota is not None:
        decision = adaptor.rate_limiter.try_acquire(*item.quota)
        if isinstance(decision, Wait):
            if item.wait_reasons != decision.reasons:
                logger.debug("LLM syscall %s waiting for %s (%s)",
                             item.syscall.get_pid(), group, ", ".join(decision.reasons))
                item.wait_reasons = decision.reasons
            item.retry_at = decision.retry_at or 0.0
            return "wait"
        if isinstance(decision, Rejected):
            _terminate(adaptor, item, 400,
                       f"Token budget exceeds quota capacity ({decision.max_token_budget})")
            return "discard"
        permit = decision
        logger.debug("LLM syscall %s admitted to %s with budget %s", item.syscall.get_pid(), *item.quota)
    if time_slice is not None:
        item.syscall.set_time_limit(time_slice)
    if item.record is not None and item.record.start_time is None:
        item.record.start_time = time.time()
    try:
        running[pool.submit(_run, adaptor, item, permit)] = item
    except RuntimeError:
        if permit is not None:
            adaptor.rate_limiter.release(permit)
        _terminate(adaptor, item, 503, "Model execution pool is stopping")
        return "discard"
    return "run"


def _dispatch(adaptor, pending, pool, running):
    blocked_groups = set()
    for _ in range(len(pending)):
        item = pending.popleft()
        if _try_dispatch(adaptor, item, pool, running, blocked_groups) == "wait":
            pending.append(item)
            if item.quota is not None:
                blocked_groups.add(item.quota[0])


def _dispatch_mlfq(adaptor, scheduler, pool, running):
    scheduler._apply_aging("LLM")
    blocked_groups = set()

    def attempt(record, item):
        return _try_dispatch(adaptor, item, pool, running, blocked_groups,
                             time_slice=float(scheduler.time_slices[record.queue]))

    while scheduler._pop_next("LLM", attempt=attempt) is not None:
        pass


def _collect(adaptor, pending, running, *, stopping=False, mlfq=None):
    for future in list(running):
        if not stopping and not future.done():
            continue
        item = running.pop(future)
        try:
            deferred = future.result()
        except Exception:
            logger.exception("Could not finish LLM attempt")
            _terminate(adaptor, item, 500, "Could not finish LLM attempt")
            continue
        if deferred is not None:
            if stopping:
                _terminate(adaptor, deferred, 503, "LLM scheduler stopped")
            elif mlfq is None:
                pending.append(deferred)
            elif deferred.retry_at:
                mlfq._requeue("LLM", deferred.record, deferred, demote=False)
            else:
                mlfq._requeue_after_slice("LLM", deferred.record, deferred)
        elif item.record is not None:
            item.record.end_time = time.time()
            item.record.slices_used += 1


def process_quota_requests(adaptor, get_request, is_active, *, time_slice=None, mlfq=None):
    """Run admission for FIFO or for time-sliced requests using the timed queue getter."""
    pending = deque()
    running = {}
    with ThreadPoolExecutor(max_workers=adaptor.max_batch_workers, thread_name_prefix="LLMQuota") as pool:
        try:
            while is_active():
                _collect(adaptor, pending, running, mlfq=mlfq)
                if mlfq is None:
                    _dispatch(adaptor, pending, pool, running)
                else:
                    _dispatch_mlfq(adaptor, mlfq, pool, running)
                try:
                    syscall = get_request()
                except Empty:
                    continue
                if is_active():
                    _enqueue(adaptor, pending, syscall, time_slice)
                    if mlfq is not None:
                        while pending:
                            item = pending.popleft()
                            item.record = mlfq._enqueue("LLM", item.syscall, payload=item)
                else:
                    _fail(syscall, 503, "LLM scheduler stopped")
        finally:
            for item in pending:
                _terminate(adaptor, item, 503, "LLM scheduler stopped")
            if mlfq is not None:
                for queue in mlfq.queues["LLM"]:
                    while queue:
                        _, item = queue.popleft()
                        _terminate(adaptor, item, 503, "LLM scheduler stopped")
            # Requests still in the ingress queue also have waiting syscall threads.
            while True:
                try:
                    syscall = get_request()
                except Empty:
                    break
                _fail(syscall, 503, "LLM scheduler stopped")
            _collect(adaptor, pending, running, stopping=True)
