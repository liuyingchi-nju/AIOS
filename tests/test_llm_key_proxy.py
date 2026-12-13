from pathlib import Path
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time

from fastapi.testclient import TestClient
from litellm import Router
import pytest
import yaml

from runtime import llm_key_proxy


def _write_config(path: Path, payload: dict) -> Path:
    path.write_text(
        yaml.safe_dump(payload, sort_keys=False),
        encoding="utf-8",
    )
    return path


def test_generic_provider_keys_build_router_deployments(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    monkeypatch.setenv("DEEPSEEK_KEY_A", "deepseek-secret-a")
    monkeypatch.setenv("DEEPSEEK_KEY_B", "deepseek-secret-b")
    monkeypatch.setenv("OPENAI_KEY_A", "openai-secret-a")
    monkeypatch.setenv("CUSTOM_BASE", "https://example.invalid/v1")
    config_path = _write_config(
        tmp_path / "pool.yaml",
        {
            "model_groups": {
                "deepseek-chat": [
                    {
                        "id": "deepseek-a",
                        "model": "deepseek/deepseek-chat",
                        "api_key_env": "DEEPSEEK_KEY_A",
                    },
                    {
                        "id": "deepseek-b",
                        "model": "deepseek/deepseek-chat",
                        "api_key_env": "DEEPSEEK_KEY_B",
                    },
                ],
                "gpt-4o-mini": [
                    {
                        "id": "openai-a",
                        "model": "openai/gpt-4o-mini",
                        "api_key_env": "OPENAI_KEY_A",
                        "api_base_env": "CUSTOM_BASE",
                    }
                ],
            }
        },
    )

    config = llm_key_proxy.load_pool_config(config_path)
    model_list = llm_key_proxy.build_router_model_list(config)

    assert len(model_list) == 3
    assert [item["model_name"] for item in model_list] == [
        "deepseek-chat",
        "deepseek-chat",
        "gpt-4o-mini",
    ]
    assert model_list[0]["litellm_params"]["api_key"] == "deepseek-secret-a"
    assert model_list[1]["litellm_params"]["api_key"] == "deepseek-secret-b"
    assert model_list[2]["litellm_params"]["api_base"] == (
        "https://example.invalid/v1"
    )


@pytest.mark.parametrize(
    ("provider", "model"),
    [
        ("deepseek", "deepseek/deepseek-chat"),
        ("openai", "openai/gpt-4o-mini"),
        ("gemini", "gemini/gemini-2.5-flash"),
        ("groq", "groq/llama-3.3-70b-versatile"),
        ("anthropic", "anthropic/claude-3-5-sonnet-latest"),
        ("huggingface", "huggingface/example/model"),
    ],
)
def test_provider_credentials_use_one_pool_schema(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    provider: str,
    model: str,
):
    env_one = f"{provider.upper()}_KEY_1"
    env_two = f"{provider.upper()}_KEY_2"
    monkeypatch.setenv(env_one, f"{provider}-one")
    monkeypatch.setenv(env_two, f"{provider}-two")
    config_path = _write_config(
        tmp_path / f"{provider}.yaml",
        {
            "model_groups": {
                f"{provider}-public": [
                    {
                        "id": f"{provider}-one",
                        "model": model,
                        "api_key_env": env_one,
                    },
                    {
                        "id": f"{provider}-two",
                        "model": model,
                        "api_key_env": env_two,
                    },
                ]
            }
        },
    )

    model_list = llm_key_proxy.build_router_model_list(
        llm_key_proxy.load_pool_config(config_path)
    )
    assert [item["model_name"] for item in model_list] == [
        f"{provider}-public",
        f"{provider}-public",
    ]
    assert [item["litellm_params"]["model"] for item in model_list] == [
        model,
        model,
    ]


def test_missing_upstream_key_fails_fast(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    monkeypatch.delenv("MISSING_PROVIDER_KEY", raising=False)
    config_path = _write_config(
        tmp_path / "pool.yaml",
        {
            "model_groups": {
                "example": [
                    {
                        "id": "missing-key",
                        "model": "openai/example",
                        "api_key_env": "MISSING_PROVIDER_KEY",
                    }
                ]
            }
        },
    )

    config = llm_key_proxy.load_pool_config(config_path)
    with pytest.raises(llm_key_proxy.KeyPoolConfigError):
        llm_key_proxy.build_router_model_list(config)


def test_literal_secret_in_pool_yaml_is_rejected(tmp_path: Path):
    config_path = _write_config(
        tmp_path / "pool.yaml",
        {
            "model_groups": {
                "example": [
                    {
                        "id": "literal-secret",
                        "model": "openai/example",
                        "params": {"api_key": "sk-should-not-be-here"},
                    }
                ]
            }
        },
    )

    with pytest.raises(llm_key_proxy.KeyPoolConfigError):
        llm_key_proxy.load_pool_config(config_path)


def test_openai_compatible_proxy_endpoint_and_authentication(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    monkeypatch.setenv("PROXY_TEST_MASTER", "local-proxy-key")
    monkeypatch.setenv("MOCK_PROVIDER_KEY_A", "provider-key-a")
    monkeypatch.setenv("MOCK_PROVIDER_KEY_B", "provider-key-b")
    config_path = _write_config(
        tmp_path / "pool.yaml",
        {
            "server": {
                "master_key_env": "PROXY_TEST_MASTER",
                "require_master_key": True,
            },
            "router": {
                "routing_strategy": "simple-shuffle",
                "num_retries": 1,
            },
            "model_groups": {
                "mock-paper": [
                    {
                        "id": "mock-key-a",
                        "model": "openai/mock-paper",
                        "api_key_env": "MOCK_PROVIDER_KEY_A",
                        "params": {"mock_response": "pool-a"},
                    },
                    {
                        "id": "mock-key-b",
                        "model": "openai/mock-paper",
                        "api_key_env": "MOCK_PROVIDER_KEY_B",
                        "params": {"mock_response": "pool-b"},
                    },
                ]
            },
        },
    )

    app = llm_key_proxy.create_app(config_path)
    with TestClient(app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["deployments"] == 2

        assert client.get("/v1/models").status_code == 401
        headers = {"Authorization": "Bearer local-proxy-key"}
        models = client.get("/v1/models", headers=headers)
        assert models.status_code == 200
        assert [item["id"] for item in models.json()["data"]] == ["mock-paper"]

        response = client.post(
            "/v1/chat/completions",
            headers=headers,
            json={
                "model": "mock-paper",
                "messages": [{"role": "user", "content": "ping"}],
            },
        )
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] in {
            "pool-a",
            "pool-b",
        }
        assert response.headers["x-llm-deployment"] in {
            "mock-key-a",
            "mock-key-b",
        }


def test_router_moves_across_keys_after_429_and_401(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    seen_keys: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            authorization = self.headers.get("Authorization", "")
            seen_keys.append(authorization)

            if authorization == "Bearer limited-key":
                status = 429
                payload = {
                    "error": {
                        "message": "rate limited",
                        "type": "rate_limit_error",
                    }
                }
            elif authorization == "Bearer invalid-key":
                status = 401
                payload = {
                    "error": {
                        "message": "invalid key",
                        "type": "authentication_error",
                    }
                }
            else:
                status = 200
                payload = {
                    "id": "chatcmpl-test",
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": "mock-model",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": "fallback-ok",
                            },
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 1,
                        "completion_tokens": 1,
                        "total_tokens": 2,
                    },
                }

            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            if status == 429:
                self.send_header("Retry-After", "1")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    try:
        router = Router(
            model_list=[
                {
                    "model_name": "pool-test",
                    "litellm_params": {
                        "model": "openai/mock-model",
                        "api_base": f"http://127.0.0.1:{port}/v1",
                        "api_key": "limited-key",
                        "order": 1,
                    },
                },
                {
                    "model_name": "pool-test",
                    "litellm_params": {
                        "model": "openai/mock-model",
                        "api_base": f"http://127.0.0.1:{port}/v1",
                        "api_key": "invalid-key",
                        "order": 2,
                    },
                },
                {
                    "model_name": "pool-test",
                    "litellm_params": {
                        "model": "openai/mock-model",
                        "api_base": f"http://127.0.0.1:{port}/v1",
                        "api_key": "healthy-key",
                        "order": 3,
                    },
                },
            ],
            routing_strategy="simple-shuffle",
            num_retries=2,
            allowed_fails=0,
            cooldown_time=2,
        )

        response = router.completion(
            model="pool-test",
            messages=[{"role": "user", "content": "ping"}],
        )
        assert response.choices[0].message.content == "fallback-ok"
        assert seen_keys == [
            "Bearer limited-key",
            "Bearer invalid-key",
            "Bearer healthy-key",
        ]
    finally:
        server.shutdown()
        thread.join(timeout=2)
