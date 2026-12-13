param(
    [string]$ConfigPath = "",
    [string]$HostAddress = "",
    [int]$Port = 0
)

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $PSScriptRoot
$python = Join-Path $projectRoot ".venv\Scripts\python.exe"

if (-not (Test-Path -LiteralPath $python)) {
    throw "Python virtual environment not found at $python"
}

if ([string]::IsNullOrWhiteSpace($ConfigPath)) {
    $ConfigPath = Join-Path $projectRoot "runtime\llm_key_proxy.yaml"
} else {
    $ConfigPath = [System.IO.Path]::GetFullPath($ConfigPath)
}

if (-not (Test-Path -LiteralPath $ConfigPath)) {
    throw "Key-pool config not found at $ConfigPath"
}

if ([string]::IsNullOrWhiteSpace($HostAddress)) {
    if ($env:LLM_KEY_PROXY_HOST) {
        $HostAddress = $env:LLM_KEY_PROXY_HOST
    } else {
        $HostAddress = "127.0.0.1"
    }
}

if ($Port -le 0) {
    if ($env:LLM_KEY_PROXY_PORT) {
        $Port = [int]$env:LLM_KEY_PROXY_PORT
    } else {
        $Port = 4000
    }
}

$env:LLM_KEY_POOL_CONFIG = $ConfigPath
$env:LITELLM_LOCAL_MODEL_COST_MAP = "True"

Push-Location $projectRoot
try {
    & $python -m uvicorn runtime.llm_key_proxy:app `
        --host $HostAddress `
        --port $Port `
        --log-level info
} finally {
    Pop-Location
}
