"""Merge legacy environment files into the project's single .env file."""

from __future__ import annotations

import argparse
import re
import secrets
from collections import OrderedDict
from pathlib import Path

from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[1]
UNIFIED_ENV = ROOT / ".env"
LEGACY_PROXY_ENV = ROOT / ".env.proxy"
EXAMPLE_ENV = ROOT / ".env.example"
LEGACY_PROXY_EXAMPLE = ROOT / ".env.proxy.example"

LOCAL_KEYS = ("LLM_PROXY_BASE", "LITELLM_MASTER_KEY")

SAFE_ENV_EXAMPLE = """\
# Unified AIOS and LiteLLM key-pool configuration.
# Copy this file to .env and fill values only in .env.

# Local LiteLLM key-pool gateway
LLM_PROXY_BASE=http://127.0.0.1:4000/v1
LITELLM_MASTER_KEY=

# Standard direct-provider keys
OPENAI_API_KEY=
GEMINI_API_KEY=
ANTHROPIC_API_KEY=
GROQ_API_KEY=
NOVITA_API_KEY=
HF_AUTH_TOKENS=

# Upstream keys used by runtime/llm_key_proxy.yaml
DEEPSEEK_API_KEY_1=
DEEPSEEK_API_KEY_2=
OPENAI_API_KEY_1=
OPENAI_API_KEY_2=
GEMINI_API_KEY_1=
GROQ_API_KEY_1=
ANTHROPIC_API_KEY_1=
HF_TOKEN_1=
HF_ENDPOINT_1=
COMPATIBLE_API_KEY_1=
COMPATIBLE_API_BASE_1=
"""

DEPRECATED_NOTE = """\
# Deprecated: all runtime configuration is stored in the project-root .env file.
# This file is retained only as a safety marker for older installations.
"""


def _quote(value: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9_./:+\-=]*", value):
        return value
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _values(path: Path, *, required: bool = False) -> dict[str, str]:
    if not path.exists():
        if required:
            raise FileNotFoundError(path)
        return {}
    parsed = dotenv_values(path, encoding="utf-8")
    return {
        str(key): str(value)
        for key, value in parsed.items()
        if value is not None and str(value) != ""
    }


def _merge(sources: list[tuple[str, dict[str, str]]]) -> OrderedDict[str, str]:
    merged: OrderedDict[str, str] = OrderedDict()
    for _name, values in sources:
        for key, value in values.items():
            merged.setdefault(key, value)

    merged.setdefault("LLM_PROXY_BASE", "http://127.0.0.1:4000/v1")
    if not merged.get("LITELLM_MASTER_KEY"):
        merged["LITELLM_MASTER_KEY"] = secrets.token_urlsafe(32)
    return merged


def _render(merged: dict[str, str]) -> str:
    lines = [
        "# Unified AIOS and LiteLLM key-pool configuration.",
        "# This file contains secrets and is ignored by Git.",
        "",
        "# Local proxy",
    ]
    for key in LOCAL_KEYS:
        lines.append(f"{key}={_quote(merged.get(key, ''))}")

    remaining = [
        key for key in merged
        if key not in LOCAL_KEYS
    ]
    if remaining:
        lines.extend(("", "# Provider credentials"))
        for key in remaining:
            lines.append(f"{key}={_quote(merged[key])}")
    lines.append("")
    return "\n".join(lines)


def _atomic_write(path: Path, text: str) -> None:
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(text, encoding="utf-8")
    temp_path.replace(path)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--apply",
        action="store_true",
        help="write the consolidated .env; without it, only show variable names",
    )
    parser.add_argument(
        "--recover-from-example",
        action="store_true",
        help="recover non-empty values accidentally placed in .env.example",
    )
    args = parser.parse_args()

    # Higher-precedence files appear first.
    sources: list[tuple[str, dict[str, str]]] = [
        (".env", _values(UNIFIED_ENV)),
        (".env.proxy", _values(LEGACY_PROXY_ENV)),
    ]
    if args.recover_from_example:
        sources.append((".env.example", _values(EXAMPLE_ENV)))
    merged = _merge(sources)

    print("Unified variable names:")
    for key in merged:
        print(f"  {key}")

    if not args.apply:
        print("dry-run only; pass --apply to write files")
        return 0

    _atomic_write(UNIFIED_ENV, _render(merged))
    _atomic_write(EXAMPLE_ENV, SAFE_ENV_EXAMPLE)
    _atomic_write(LEGACY_PROXY_ENV, DEPRECATED_NOTE)
    _atomic_write(LEGACY_PROXY_EXAMPLE, DEPRECATED_NOTE)
    print(f"wrote {UNIFIED_ENV}")
    print("scrubbed real values from example and legacy files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
