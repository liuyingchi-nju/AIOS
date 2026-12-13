from types import SimpleNamespace
from unittest.mock import patch

from aios.llm_core.adapter import LLMAdapter, _consume_stream


def _adapter():
    adapter = LLMAdapter.__new__(LLMAdapter)
    adapter.use_context_manager = False
    adapter.context_manager = None
    adapter.request_timeout_seconds = 30
    return adapter


def _fake_response():
    return SimpleNamespace(
        choices=[
            SimpleNamespace(
                message=SimpleNamespace(content="ok"),
            )
        ],
        usage=None,
    )


def test_none_max_tokens_is_omitted_from_model_request():
    adapter = _adapter()
    with patch("litellm.completion", return_value=_fake_response()) as completion:
        text, finished = adapter._get_model_response(
            model_name="test",
            model="deepseek/deepseek-chat",
            messages=[{"role": "user", "content": "ping"}],
            tools=None,
            llm_syscall=None,
            max_tokens=None,
        )

    assert text == "ok"
    assert finished is True
    assert "max_tokens" not in completion.call_args.kwargs


def test_explicit_max_tokens_is_forwarded():
    adapter = _adapter()
    with patch("litellm.completion", return_value=_fake_response()) as completion:
        adapter._get_model_response(
            model_name="test",
            model="deepseek/deepseek-chat",
            messages=[{"role": "user", "content": "ping"}],
            tools=None,
            llm_syscall=None,
            max_tokens=10_000,
        )

    assert completion.call_args.kwargs["max_tokens"] == 10_000


def test_streaming_chunks_are_forwarded_and_joined():
    chunks = [
        SimpleNamespace(
            choices=[
                SimpleNamespace(delta=SimpleNamespace(content="第一段"))
            ]
        ),
        SimpleNamespace(
            choices=[
                SimpleNamespace(delta=SimpleNamespace(content="，第二段"))
            ]
        ),
    ]
    received = []

    text = _consume_stream(chunks, received.append)

    assert text == "第一段，第二段"
    assert received == ["第一段", "，第二段"]
