# Runs tests with the race detector inside a Linux golang container.
# The race detector requires cgo, which is usually unavailable on Windows.
#
#   .\scripts\test-race.ps1               # unit tests
#   .\scripts\test-race.ps1 -Integration  # unit + integration tests
param([switch]$Integration)

# Note: no $ErrorActionPreference = 'Stop' here. Windows PowerShell 5.1 would
# turn docker's progress output on stderr into a terminating error.
$goImage = if ($env:GO_IMAGE) { $env:GO_IMAGE } else { 'golang:1.26' }
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path

$testCmd = 'go test -race -count=1 ./...'
if ($Integration) {
    $testCmd += ' && go test -race -count=1 -tags=integration ./tests/integration/...'
}

docker run --rm `
    -v "${root}:/src" -w /src `
    -v hookflow-gomod:/go/pkg/mod `
    -v hookflow-gobuild:/root/.cache/go-build `
    -v /var/run/docker.sock:/var/run/docker.sock `
    -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal `
    --add-host=host.docker.internal:host-gateway `
    $goImage sh -c $testCmd
exit $LASTEXITCODE
