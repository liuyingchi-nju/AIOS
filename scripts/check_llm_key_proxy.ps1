param(
    [string]$BaseUrl = "http://127.0.0.1:4000"
)

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $PSScriptRoot

if (-not $env:LITELLM_MASTER_KEY) {
    $envFile = Join-Path $projectRoot ".env"
    if (Test-Path -LiteralPath $envFile) {
        $line = Get-Content -LiteralPath $envFile |
            Where-Object { $_ -match '^\s*LITELLM_MASTER_KEY\s*=' } |
            Select-Object -First 1
        if ($line) {
            $value = ($line -split '=', 2)[1].Trim()
            $env:LITELLM_MASTER_KEY = $value.Trim([char[]]@("'", '"'))
        }
    }
}

$health = Invoke-RestMethod -Uri "$BaseUrl/health" -Method Get -TimeoutSec 10
$headers = @{}
if ($env:LITELLM_MASTER_KEY) {
    $headers["Authorization"] = "Bearer $env:LITELLM_MASTER_KEY"
}
$models = Invoke-RestMethod `
    -Uri "$BaseUrl/v1/models" `
    -Method Get `
    -Headers $headers `
    -TimeoutSec 10

Write-Host "Proxy status: $($health.status)"
Write-Host "Deployments: $($health.deployments)"
foreach ($group in $health.model_groups.PSObject.Properties) {
    Write-Host "  $($group.Name): $($group.Value) keys"
}

Write-Host "Public models:"
foreach ($model in $models.data) {
    Write-Host "  $($model.id)"
}
