from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from aios.context.simple_context import SimpleContextManager


def chunk(content, finish=None):
    choice = SimpleNamespace(delta=SimpleNamespace(content=content), finish_reason=finish)
    return SimpleNamespace(choices=[choice])


class ModelStreamTest(TestCase):
    def setUp(self):
        with patch("aios.context.base.os.makedirs"):
            self.manager = SimpleContextManager()
        self.messages = [{"role": "user", "content": "Question"}]

    def generate(self, time_limit):
        return self.manager.generate_response_with_interruption(
            "mock", "mock", self.messages, None, "text", 0, 20, 1, time_limit,
        )

    def test_time_slice_carries_prefix_to_next_call_and_closes_both_streams(self):
        first = Mock()
        first.__iter__ = Mock(return_value=iter([chunk("hello ")]))
        second = Mock()
        second.__iter__ = Mock(return_value=iter([chunk("world", "stop")]))
        with patch.object(self.manager, "get_streaming_completion_response", side_effect=[first, second]) as start:
            self.assertEqual(self.generate(0), ("hello ", False))
            self.assertEqual(self.generate(None), ("hello world", True))
        self.assertEqual(self.messages, [{"role": "user", "content": "Question"}])
        self.assertIn({"role": "assistant", "content": "hello "}, start.call_args.args[2])
        self.assertIsNone(self.manager.load_context(1))
        first.close.assert_called_once()
        second.close.assert_called_once()

    def test_truncated_stream_is_closed_and_reports_failure(self):
        stream = Mock()
        stream.__iter__ = Mock(return_value=iter([chunk("partial")]))
        with patch.object(self.manager, "get_streaming_completion_response", return_value=stream):
            with self.assertRaisesRegex(RuntimeError, "finish reason"):
                self.generate(None)
        stream.close.assert_called_once()
