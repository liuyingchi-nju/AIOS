import time
from queue import Queue
from threading import Event, Thread
from unittest import TestCase
from unittest.mock import Mock

from cerebrum.llm.apis import LLMResponse

from aios.llm_core.rate_limiter import QuotaConfig, RateLimiter, Wait
from aios.llm_core.retry_policy import ModelRateLimited, RetryPolicy
from aios.scheduler.quota_dispatch import process_quota_requests


class QuotaDispatchTest(TestCase):
    def setUp(self):
        quota = QuotaConfig(20, 1000, 2, 1000, 1)
        self.adapter = Mock(
            max_batch_workers=2,
            wait_timeout_seconds=10,
            rate_limiter=RateLimiter({"shared": quota, "other": quota}),
        )
        self.adapter.route_llm_syscalls.side_effect = lambda calls: {
            calls[0].model_idx: calls
        }
        self.adapter.quota_request.side_effect = lambda _, call: (call.group, call.budget)
        self.queue = Queue()
        self.active = Event()
        self.active.set()
        self.unblock = Event()

    def start_dispatch(self):
        thread = Thread(
            target=process_quota_requests,
            args=(self.adapter, lambda: self.queue.get(timeout=0.01), self.active.is_set),
            daemon=True,
        )
        thread.start()
        self.addCleanup(self.stop_dispatch, thread)
        return thread

    def stop_dispatch(self, thread):
        self.active.clear()
        self.unblock.set()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())

    def add_call(self, group, model_idx=0, budget=10):
        call = Mock(group=group, model_idx=model_idx, budget=budget, event=Event())
        self.queue.put(call)
        return call

    def test_shared_quota_waiter_leaves_worker_available_for_another_group(self):
        slow = self.add_call("shared")
        waiting = self.add_call("shared", model_idx=1)
        other = self.add_call("other", model_idx=2)
        started = Event()

        def execute(_, call):
            if call is slow:
                started.set()
                if not self.unblock.wait(3):
                    raise TimeoutError
            return call, LLMResponse(response_message="ok", finished=True)

        self.adapter.execute_llm_syscall.side_effect = execute
        self.start_dispatch()
        self.assertTrue(started.wait(2))
        self.assertTrue(other.event.wait(2))
        self.assertFalse(slow.event.is_set())
        self.assertFalse(waiting.event.is_set())
        self.assertNotIn(waiting, [call.args[1] for call in self.adapter.execute_llm_syscall.call_args_list])
        self.unblock.set()
        self.assertTrue(slow.event.wait(2))
        self.assertTrue(waiting.event.wait(2))

    def test_expiry_and_oversized_request_are_terminal(self):
        self.adapter.wait_timeout_seconds = 0.05
        self.adapter.rate_limiter.defer("shared", float(10**15))
        waiting = self.add_call("shared")
        oversized = self.add_call("other", budget=1001)
        self.start_dispatch()
        self.assertTrue(oversized.event.wait(2))
        self.assertTrue(waiting.event.wait(2))
        self.assertEqual(oversized.set_response.call_args.args[0].status_code, 400)
        self.assertEqual(waiting.set_response.call_args.args[0].status_code, 503)
        waiting.set_status.assert_called_once_with("done")
        self.adapter.execute_llm_syscall.assert_not_called()

    def test_shutdown_releases_pending_call_without_dispatch(self):
        limiter = self.adapter.rate_limiter
        limiter.defer("shared", float(10**15))
        waiting = self.add_call("shared")
        routed = Event()

        def route(calls):
            routed.set()
            return {0: calls}

        self.adapter.route_llm_syscalls.side_effect = route
        thread = self.start_dispatch()
        self.assertTrue(routed.wait(2))
        self.stop_dispatch(thread)
        self.assertTrue(waiting.event.is_set())
        self.assertEqual(waiting.set_response.call_args.args[0].status_code, 503)
        self.adapter.execute_llm_syscall.assert_not_called()

    def test_execution_exception_releases_permit_for_next_request(self):
        first = self.add_call("shared")
        second = self.add_call("shared")
        self.adapter.execute_llm_syscall.side_effect = [
            RuntimeError("test worker failure"),
            (second, LLMResponse(response_message="ok", finished=True)),
        ]
        with self.assertLogs("aios.scheduler.quota_dispatch", level="ERROR"):
            self.start_dispatch()
            self.assertTrue(first.event.wait(2))
            self.assertTrue(second.event.wait(2))
        self.assertEqual(first.set_response.call_args.args[0].status_code, 500)
        self.assertEqual(second.set_response.call_args.args[0].response_message, "ok")

    def test_retry_cooling_down_leaves_worker_available(self):
        self.adapter.retry_policy = RetryPolicy(max_retries=1)
        self.adapter.context_manager = None
        attempt_times = []
        cooled = Event()
        release = self.adapter.rate_limiter.release

        def record_release(permit, *, retry_at=None):
            result = release(permit, retry_at=retry_at)
            if retry_at is not None:
                cooled.set()
            return result

        self.adapter.rate_limiter.release = record_release
        rejected = self.add_call("shared")
        unrelated = self.add_call("other", model_idx=1)

        def execute(_, call):
            if call is rejected:
                attempt_times.append(time.monotonic())
                if len(attempt_times) == 1:
                    raise ModelRateLimited({"Retry-After": "0.3"})
            return call, LLMResponse(response_message="ok", finished=True)

        self.adapter.execute_llm_syscall.side_effect = execute
        self.start_dispatch()
        self.assertTrue(unrelated.event.wait(2))
        self.assertTrue(cooled.wait(2))
        self.assertFalse(rejected.event.is_set())
        decision = self.adapter.rate_limiter.try_acquire("shared", 1)
        self.assertIsInstance(decision, Wait)
        self.assertEqual(decision.reasons, ("cooldown",))
        self.assertTrue(rejected.event.wait(2))
        self.assertEqual(len(attempt_times), 2)
        self.assertGreaterEqual(attempt_times[1] - attempt_times[0], 0.3)
