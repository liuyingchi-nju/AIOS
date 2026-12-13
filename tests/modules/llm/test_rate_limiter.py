from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import TestCase

from aios.llm_core.rate_limiter import Permit, QuotaConfig, RateLimiter, Rejected, Wait


class RateLimiterTest(TestCase):
    def setUp(self):
        self.now = 1000.0

    def limiter(self, config):
        return RateLimiter({"shared": config, "other": config}, clock=lambda: self.now)

    def test_refill_and_independent_groups(self):
        limiter = self.limiter(QuotaConfig(30, 60, 1, 3, 2, rolling_window=False))
        first = limiter.try_acquire("shared", 3)
        self.assertIsInstance(first, Permit)
        self.assertEqual(limiter.try_acquire("shared", 3), Wait(("rpm", "tpm"), 1003.0))
        self.assertIsInstance(limiter.try_acquire("other", 3), Permit)
        self.now = 1002.0
        self.assertEqual(limiter.try_acquire("shared", 3), Wait(("tpm",), 1003.0))
        # The unsuccessful admission did not consume the replenished request.
        self.assertIsInstance(limiter.try_acquire("shared", 2), Permit)

    def test_rolling_rpm_persists_after_concurrency_release(self):
        limiter = self.limiter(QuotaConfig(2, 100, 2, 100, 2))
        for _ in range(2):
            self.assertTrue(limiter.release(limiter.try_acquire("shared", 1)))
        self.now += 30
        self.assertEqual(limiter.try_acquire("shared", 1), Wait(("rpm",), 1060.25))
        self.now += 30
        self.assertEqual(limiter.try_acquire("shared", 1), Wait(("rpm",), 1060.25))
        self.now = 1060.25
        self.assertIsInstance(limiter.try_acquire("shared", 1), Permit)

    def test_rolling_tpm_waits_for_enough_entries_to_expire(self):
        limiter = self.limiter(QuotaConfig(20, 10, 20, 20, 4))
        self.assertIsInstance(limiter.try_acquire("shared", 3), Permit)
        self.now += 10
        self.assertIsInstance(limiter.try_acquire("shared", 4), Permit)
        self.now += 20
        self.assertEqual(limiter.try_acquire("shared", 8), Wait(("tpm",), 1070.25))
        self.now = 1060.0
        self.assertEqual(limiter.try_acquire("shared", 8), Wait(("tpm",), 1070.25))
        self.now = 1070.25
        self.assertIsInstance(limiter.try_acquire("shared", 8), Permit)

    def test_cooldown_and_release_are_atomic(self):
        limiter = self.limiter(QuotaConfig(60, 600, 10, 100, 1))
        permit = limiter.try_acquire("shared", 1)
        self.assertEqual(limiter.try_acquire("shared", 1), Wait(("concurrency",), None))
        self.assertTrue(limiter.release(permit, retry_at=1004.0))
        self.assertFalse(limiter.release(permit, retry_at=1020.0))
        self.assertFalse(limiter.release(Permit("shared")))
        limiter.defer("shared", 1003.0)
        self.assertEqual(limiter.try_acquire("shared", 1), Wait(("cooldown",), 1004.0))
        self.assertIsInstance(limiter.try_acquire("other", 1), Permit)
        self.now = 1004.0
        self.assertIsInstance(limiter.try_acquire("shared", 1), Permit)

    def test_simultaneous_admission_respects_shared_concurrency(self):
        limiter = self.limiter(QuotaConfig(12, 120, 12, 120, 4))
        barrier = Barrier(12, timeout=10)

        def attempt(_):
            barrier.wait()
            return limiter.try_acquire("shared", 10)

        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(attempt, range(12)))
        permits = [result for result in results if isinstance(result, Permit)]
        self.assertEqual(len(permits), 4)
        self.assertEqual(results.count(Wait(("concurrency",), None)), 8)
        for permit in permits:
            self.assertTrue(limiter.release(permit))
        # The eight unsuccessful attempts left exactly eight request budgets.
        for _ in range(8):
            permit = limiter.try_acquire("shared", 10)
            self.assertIsInstance(permit, Permit)
            self.assertTrue(limiter.release(permit))
        self.assertEqual(limiter.try_acquire("shared", 10), Wait(("rpm", "tpm"), 1060.25))

    def test_invalid_configuration_and_impossible_budget(self):
        with self.assertRaisesRegex(ValueError, "rpm"):
            QuotaConfig(0, 10, 1, 20, 1)
        limiter = self.limiter(QuotaConfig(30, 10, 1, 20, 1))
        self.assertEqual(limiter.try_acquire("shared", 11), Rejected(10))
        with self.assertRaisesRegex(ValueError, "token_budget"):
            limiter.try_acquire("shared", -1)
        with self.assertRaises(KeyError):
            limiter.try_acquire("unknown", 1)
        self.assertIsInstance(limiter.try_acquire("shared", 10), Permit)
