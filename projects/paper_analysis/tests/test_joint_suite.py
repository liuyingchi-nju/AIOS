import threading
import time
from unittest import TestCase

from projects.paper_analysis.benchmarks.mock_model_api import DEEP_INSTRUCTIONS, Model
from projects.paper_analysis.benchmarks.run_joint_suite import GROUPS, Integration, require_resume_trace
from projects.paper_analysis.benchmarks.run_rate_limit_suite import WORKLOADS


class JointSuiteTest(TestCase):
    def test_configuration_matrix(self):
        integration = Integration({
            "config": {"scheduler": "scheduler.policy", "checkpoint_enabled": "checkpoint.enabled",
                       "redis_url": "checkpoint.url"},
            "scheduler_values": {"fifo": "fifo", "mlfq": "mlfq"},
        }, "redis://localhost/1")
        for group, (limit, scheduler, checkpoint) in GROUPS.items():
            config = integration.config(group, WORKLOADS["mixed"], "http://localhost:18401")
            self.assertEqual(config["llms"]["rate_limit"]["enabled"], limit)
            self.assertEqual(config["scheduler"]["policy"], scheduler)
            self.assertEqual(config["checkpoint"]["enabled"], checkpoint)

    def test_resume_trace_distinguishes_replay_and_retry(self):
        before = [{"step": step, "status": 200, "held": step == 6} for step in range(1, 7)]
        after = [{"step": step, "status": status}
                 for step, status in [(6, 429), (6, 200), (7, 200), (8, 200)]]
        require_resume_trace(before, after)
        with self.assertRaisesRegex(RuntimeError, "already committed"):
            require_resume_trace(before, after + [{"step": 5, "status": 429}])
        before[-1]["finished_at"] = 1
        with self.assertRaisesRegex(RuntimeError, "not held"):
            require_resume_trace(before, after)

    def test_mock_holds_step_six_once(self):
        model = Model(120, 2, 0, hold_step_six=True)
        prompt = f"[benchmark:abcdef:deep:1]\n当前分析任务：{DEEP_INSTRUCTIONS[5]}"
        payload = {"model": "mock", "messages": [{"content": prompt}]}
        responses = []

        def request():
            with model.complete(payload) as (status, _, _):
                responses.append(status)

        worker = threading.Thread(target=request)
        worker.start()
        try:
            deadline = time.monotonic() + 2
            while not model.events and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(model.events[0]["step"], 6)
            self.assertTrue(model.events[0]["held"])
            self.assertNotIn("finished_at", model.events[0])
            self.assertEqual(responses, [])
        finally:
            model.step_six_release.set()
            worker.join(2)
        request()
        self.assertEqual(responses, [503, 200])
        self.assertFalse(model.events[-1]["held"])
