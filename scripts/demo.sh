#!/usr/bin/env bash
# Runs the ShopSphere demonstration end to end. Requires only Docker.
#
#   ./scripts/demo.sh            build, start everything and run the demo
#   ./scripts/demo.sh --no-build reuse the existing image
#
# The demo's receivers are http:// services on the private Docker network, so
# the API and worker are (re)started with the development-only destination
# policy (ALLOW_INSECURE_HTTP, SSRF_ALLOWED_CIDRS). Never use these settings
# in production.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -f .env ]] || { cp .env.example .env; echo "created .env from .env.example"; }

export ALLOW_INSECURE_HTTP=true
export SSRF_ALLOWED_CIDRS="172.16.0.0/12,192.168.0.0/16"

BUILD=--build
[[ "${1:-}" == "--no-build" ]] && BUILD=

echo "Starting HookFlow and the ShopSphere services…"
docker compose --profile demo up -d $BUILD --wait --wait-timeout 300 \
  postgres redis api worker payment-analytics inventory-service shipping-provider notification-service > /dev/null
docker compose --profile demo run --rm demo
