from types import SimpleNamespace

from projects.paper_analysis.web_tasks import _run_llm


def _capture_query(mode: str):
    captured = {}

    def execute_request(_agent_name, query):
        captured["query"] = query
        return {
            "response": SimpleNamespace(
                status_code=200,
                error=None,
                response_message="ok",
            )
        }

    assert _run_llm(execute_request, "测试内容", mode) == "ok"
    return captured["query"]


def test_quick_mode_uses_10000_output_tokens():
    query = _capture_query("quick")
    assert query.max_new_tokens == 10_000


def test_deep_mode_omits_output_limit():
    query = _capture_query("deep")
    assert query.max_new_tokens is None
