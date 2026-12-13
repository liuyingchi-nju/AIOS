from types import SimpleNamespace
from unittest import TestCase

from aios.llm_core.retry_policy import ModelRateLimited, RetryPolicy, retry_after_seconds


class RetryPolicyTest(TestCase):
    def test_retry_after_seconds_and_http_date(self):
        self.assertEqual(retry_after_seconds({"Retry-After": "5"}, 0), 5)
        self.assertEqual(
            retry_after_seconds({"Retry-After": "Thu, 01 Jan 1970 00:00:08 GMT"}, 3), 5,
        )
        for value in ("inf", "invalid"):
            with self.subTest(value=value):
                self.assertIsNone(retry_after_seconds({"Retry-After": value}, 0))

    def test_backoff_caps_with_jitter_and_honors_server_delay(self):
        policy = RetryPolicy(base_delay_seconds=2, max_delay_seconds=5)
        for retries, cap in [(0, 2), (1, 4), (2, 5), (30, 5)]:
            delay = policy.delay({}, retries)
            self.assertGreaterEqual(delay, cap / 2)
            self.assertLessEqual(delay, cap)
        self.assertEqual(policy.delay({"Retry-After": "45"}, 0), 45)

    def test_wrapped_error_preserves_retry_after_from_original_response(self):
        inner = Exception("original")
        inner.response = SimpleNamespace(headers={"retry-after": "5"})
        outer = Exception("wrapper")
        outer.__context__ = inner
        self.assertEqual(RetryPolicy().delay(ModelRateLimited.from_provider(outer).headers, 0), 5)
