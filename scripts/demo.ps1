# Runs the ShopSphere demonstration end to end (Windows PowerShell). Requires only Docker.
#
#   .\scripts\demo.ps1            build, start everything and run the demo
#   .\scripts\demo.ps1 -NoBuild   reuse the existing image
#
# The demo's receivers are http:// services on the private Docker network, so the
# API and worker run with the development-only destination policy. Never use
# these settings in production.
param([switch]$NoBuild)

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location $root
if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "created .env from .env.example" }

$env:ALLOW_INSECURE_HTTP = 'true'
$env:SSRF_ALLOWED_CIDRS = '172.16.0.0/12,192.168.0.0/16'

$build = @()
if (-not $NoBuild) { $build = @('--build') }

Write-Host "Starting HookFlow and the ShopSphere services..."
docker compose --profile demo up -d @build --wait --wait-timeout 300 `
    postgres redis api worker payment-analytics inventory-service shipping-provider notification-service | Out-Null
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
docker compose --profile demo run --rm demo
exit $LASTEXITCODE
