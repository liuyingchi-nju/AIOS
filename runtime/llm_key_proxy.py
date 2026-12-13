"""OpenAI-compatible local gateway backed by LiteLLM's multi-deployment router.

The gateway exposes one public model name for a group of deployments. Each
deployment can use a different upstream provider credential, while LiteLLM
handles load balancing, retries, failure cooldowns, and provider-specific
request translation.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import re
from contextlib import asynccontextmanager
from copy import deepcopy
from pathlib import Path
from typing import Any

os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator
import yaml

import litellm
from litellm import Router

litellm.drop_params = True


ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = ROOT_DIR / "runtime" / "llm_key_proxy.yaml"
logger = logging.getLogger(__name__)

_SENSITIVE_TOKEN = re.compile(
    r"(?i)(bearer\s+|sk-|hf_|gsk_|aiza)[A-Za-z0-9_./+\-=]{6,}"
)


class KeyPoolConfigError(ValueError):
    """Raised when the key-pool configuration is invalid."""


class ServerConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    master_key_env: str = "LITELLM_MASTER_KEY"
    require_master_key: bool = True


class RouterConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    routing_strategy: str = "simple-shuffle"
    num_retries: int = Field(default=2, ge=0)
    allowed_fails: int = Field(default=1, ge=0)
    cooldown_time: int = Field(default=30, ge=1)
    timeout: float = Field(default=180, gt=0)
    enforce_model_rate_limits: bool = True


class DeploymentSpec(BaseModel):
    """One upstream credential and its provider-specific parameters."""

    model_config = ConfigDict(extra="forbid")

    id: str
    model: str
    api_key_env: str | None = None
    api_base_env: str | None = None
    api_version_env: str | None = None
    organization_env: str | None = None
    rpm: int | None = Field(default=None, ge=1)
    tpm: int | None = Field(default=None, ge=1)
    weight: float | None = Field(default=None, gt=0)
    order: int | None = Field(default=None, ge=1)
    params: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_identity_and_auth(self):
        if not self.id.strip():
            raise ValueError("deployment id must not be empty")
        if not self.model.strip():
            raise ValueError("deployment model must not be empty")
        _validate_secret_references(self.params)
        if not self.api_key_env and not _contains_secret_reference(self.params):
            raise ValueError(
                "each deployment needs api_key_env; do not put the key itself in YAML"
            )
        return self


_SECRET_PARAM_NAMES = {
    "api_key",
    "api_token",
    "access_token",
    "auth_token",
    "bearer_token",
    "client_secret",
    "password",
    "secret",
    "token",
    "aws_secret_access_key",
    "vertex_credentials",
}


def _iter_secret_params(value: Any, path: str = "params"):
    if isinstance(value, dict):
        for key, item in value.items():
            child_path = f"{path}.{key}"
            if str(key).lower() in _SECRET_PARAM_NAMES:
                yield child_path, item
            yield from _iter_secret_params(item, child_path)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _iter_secret_params(item, f"{path}[{index}]")


def _validate_secret_references(params: dict[str, Any]) -> None:
    for path, value in _iter_secret_params(params):
        if not isinstance(value, str) or not value.startswith("os.environ/"):
            raise ValueError(
                f"{path} must use an os.environ/NAME reference, not a literal secret"
            )


def _contains_secret_reference(params: dict[str, Any]) -> bool:
    return any(
        isinstance(value, str) and value.startswith("os.environ/")
        for _, value in _iter_secret_params(params)
    )


class PoolConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    server: ServerConfig = Field(default_factory=ServerConfig)
    router: RouterConfig = Field(default_factory=RouterConfig)
    model_groups: dict[str, list[DeploymentSpec]]

    @model_validator(mode="after")
    def validate_groups(self):
        if not self.model_groups:
            raise ValueError("model_groups must contain at least one model group")

        seen_ids: set[str] = set()
        for public_name, deployments in self.model_groups.items():
            if not public_name.strip():
                raise ValueError("model group name must not be empty")
            if not deployments:
                raise ValueError(f"model group {public_name!r} has no deployments")
            for deployment in deployments:
                if deployment.id in seen_ids:
                    raise ValueError(f"duplicate deployment id: {deployment.id}")
                seen_ids.add(deployment.id)
        return self


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise KeyPoolConfigError(
            f"required environment variable {name!r} is missing or empty"
        )
    return value


def _expand_env_reference(value: Any) -> Any:
    """Expand the common LiteLLM ``os.environ/NAME`` reference recursively."""
    if isinstance(value, str) and value.startswith("os.environ/"):
        return _required_env(value.split("/", 1)[1])
    if isinstance(value, list):
        return [_expand_env_reference(item) for item in value]
    if isinstance(value, dict):
        return {
            key: _expand_env_reference(item)
            for key, item in value.items()
        }
    return value


def load_pool_config(path: str | Path) -> PoolConfig:
    config_path = Path(path)
    if not config_path.exists():
        raise KeyPoolConfigError(f"key-pool config not found: {config_path}")
    try:
        payload = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise KeyPoolConfigError(f"could not read key-pool config: {exc}") from exc
    if not isinstance(payload, dict):
        raise KeyPoolConfigError("key-pool config root must be a mapping")
    try:
        return PoolConfig.model_validate(payload)
    except Exception as exc:
        raise KeyPoolConfigError(str(exc)) from exc


def build_router_model_list(config: PoolConfig) -> list[dict[str, Any]]:
    """Build one LiteLLM deployment per upstream key."""
    model_list: list[dict[str, Any]] = []

    for public_name, deployments in config.model_groups.items():
        for deployment in deployments:
            params = deepcopy(deployment.params)
            if deployment.api_key_env:
                params["api_key"] = _required_env(deployment.api_key_env)
            if deployment.api_base_env:
                params["api_base"] = _required_env(deployment.api_base_env)
            if deployment.api_version_env:
                params["api_version"] = _required_env(
                    deployment.api_version_env
                )
            if deployment.organization_env:
                params["organization"] = _required_env(
                    deployment.organization_env
                )
            if deployment.rpm is not None:
                params["rpm"] = deployment.rpm
            if deployment.tpm is not None:
                params["tpm"] = deployment.tpm
            if deployment.weight is not None:
                params["weight"] = deployment.weight
            if deployment.order is not None:
                params["order"] = deployment.order

            params = _expand_env_reference(params)
            params["model"] = deployment.model
            model_list.append(
                {
                    "model_name": public_name,
                    "litellm_params": params,
                    "model_info": {
                        "id": deployment.id,
                        "key_id": deployment.id,
                    },
                }
            )

    return model_list


class KeyPoolRuntime:
    def __init__(self, config: PoolConfig):
        self.config = config
        self.model_names = tuple(config.model_groups)
        self.deployment_counts = {
            name: len(deployments)
            for name, deployments in config.model_groups.items()
        }
        self.master_key = (
            _required_env(config.server.master_key_env)
            if config.server.require_master_key
            else None
        )
        self.router = Router(
            model_list=build_router_model_list(config),
            routing_strategy=config.router.routing_strategy,
            num_retries=config.router.num_retries,
            allowed_fails=config.router.allowed_fails,
            cooldown_time=config.router.cooldown_time,
            timeout=config.router.timeout,
            enable_pre_call_checks=True,
            optional_pre_call_checks=(
                ["enforce_model_rate_limits"]
                if config.router.enforce_model_rate_limits
                else None
            ),
        )

    def authorize(self, authorization: str | None) -> None:
        if self.master_key is None:
            return
        scheme, _, supplied = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not supplied:
            raise HTTPException(status_code=401, detail="missing proxy bearer token")
        if not hmac.compare_digest(supplied, self.master_key):
            raise HTTPException(status_code=401, detail="invalid proxy bearer token")


def _response_payload(response: Any) -> dict[str, Any]:
    if hasattr(response, "model_dump"):
        return response.model_dump()
    if isinstance(response, dict):
        return response
    raise TypeError(f"unsupported LiteLLM response type: {type(response).__name__}")


def _safe_error_message(exc: Exception) -> str:
    return _SENSITIVE_TOKEN.sub("[REDACTED]", str(exc))


def _proxy_status_code(exc: Exception) -> int:
    for name in ("status_code", "code"):
        value = getattr(exc, name, None)
        if isinstance(value, int) and 400 <= value <= 599:
            return value
    return 502


def _deployment_header(response: Any) -> dict[str, str]:
    hidden = getattr(response, "_hidden_params", None) or {}
    model_id = hidden.get("model_id")
    return {"X-LLM-Deployment": str(model_id)} if model_id else {}


def create_app(config_path: str | Path | None = None) -> FastAPI:
    config_file = Path(
        config_path
        or os.getenv("LLM_KEY_POOL_CONFIG")
        or DEFAULT_CONFIG_PATH
    ).resolve()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        load_dotenv(ROOT_DIR / ".env", override=False)
        config = load_pool_config(config_file)
        runtime = KeyPoolRuntime(config)
        application.state.pool = runtime
        logger.info(
            "LLM key pool ready: groups=%s deployments=%s",
            {name: runtime.deployment_counts[name] for name in runtime.model_names},
            sum(runtime.deployment_counts.values()),
        )
        yield

    app = FastAPI(
        title="AIOS LiteLLM Key Pool",
        version="1.0.0",
        lifespan=lifespan,
    )

    def runtime(request: Request) -> KeyPoolRuntime:
        pool = getattr(request.app.state, "pool", None)
        if pool is None:
            raise HTTPException(status_code=503, detail="key pool is not ready")
        return pool

    def authorize(
        request: Request,
        authorization: str | None = Header(default=None),
    ) -> KeyPoolRuntime:
        pool = runtime(request)
        pool.authorize(authorization)
        return pool

    @app.get("/health")
    async def health(request: Request):
        pool = runtime(request)
        return {
            "status": "ok",
            "model_groups": pool.deployment_counts,
            "deployments": sum(pool.deployment_counts.values()),
        }

    @app.get("/v1/models")
    async def models(
        request: Request,
        authorization: str | None = Header(default=None),
    ):
        pool = authorize(request, authorization)
        created = 0
        return {
            "object": "list",
            "data": [
                {
                    "id": name,
                    "object": "model",
                    "created": created,
                    "owned_by": "aios-key-pool",
                }
                for name in pool.model_names
            ],
        }

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        pool = authorize(
            request,
            request.headers.get("authorization"),
        )
        payload = await request.json()
        if not isinstance(payload, dict) or not payload.get("model"):
            raise HTTPException(status_code=400, detail="model is required")
        if payload["model"] not in pool.model_names:
            raise HTTPException(status_code=404, detail="unknown model group")

        try:
            if payload.get("stream"):
                stream = await pool.router.acompletion(**payload)

                async def event_stream():
                    try:
                        async for chunk in stream:
                            yield (
                                "data: "
                                + json.dumps(
                                    _response_payload(chunk),
                                    ensure_ascii=False,
                                )
                                + "\n\n"
                            )
                        yield "data: [DONE]\n\n"
                    except Exception as exc:
                        logger.warning(
                            "streaming proxy request failed: %s",
                            _safe_error_message(exc),
                        )
                        yield (
                            "data: "
                            + json.dumps(
                                {
                                    "error": {
                                        "message": _safe_error_message(exc),
                                        "type": type(exc).__name__,
                                    }
                                },
                                ensure_ascii=False,
                            )
                            + "\n\n"
                        )

                return StreamingResponse(
                    event_stream(),
                    media_type="text/event-stream",
                )

            response = await pool.router.acompletion(**payload)
            return JSONResponse(
                _response_payload(response),
                headers=_deployment_header(response),
            )
        except HTTPException:
            raise
        except Exception as exc:
            logger.warning(
                "proxy request failed model=%s error=%s",
                payload.get("model"),
                _safe_error_message(exc),
            )
            raise HTTPException(
                status_code=_proxy_status_code(exc),
                detail={
                    "message": _safe_error_message(exc),
                    "type": type(exc).__name__,
                },
            ) from exc

    @app.post("/v1/embeddings")
    async def embeddings(request: Request):
        pool = authorize(
            request,
            request.headers.get("authorization"),
        )
        payload = await request.json()
        if not isinstance(payload, dict) or not payload.get("model"):
            raise HTTPException(status_code=400, detail="model is required")
        if payload["model"] not in pool.model_names:
            raise HTTPException(status_code=404, detail="unknown model group")
        try:
            response = await pool.router.aembedding(**payload)
            return JSONResponse(
                _response_payload(response),
                headers=_deployment_header(response),
            )
        except HTTPException:
            raise
        except Exception as exc:
            logger.warning(
                "embedding proxy request failed model=%s error=%s",
                payload.get("model"),
                _safe_error_message(exc),
            )
            raise HTTPException(
                status_code=_proxy_status_code(exc),
                detail={
                    "message": _safe_error_message(exc),
                    "type": type(exc).__name__,
                },
            ) from exc

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    load_dotenv(ROOT_DIR / ".env", override=False)
    uvicorn.run(
        app,
        host=os.getenv("LLM_KEY_PROXY_HOST", "127.0.0.1"),
        port=int(os.getenv("LLM_KEY_PROXY_PORT", "4000")),
    )
