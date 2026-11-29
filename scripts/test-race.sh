#!/usr/bin/env sh
# Runs the unit tests (and, with INTEGRATION=1, the integration tests) with the
# race detector inside a Linux golang container. The race detector needs cgo,
# which is not always available on developer machines (e.g. Windows without gcc).
#
# Integration tests start sibling containers through the host Docker socket.
set -eu

GO_IMAGE="${GO_IMAGE:-golang:1.26}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

TEST_CMD="go test -race -count=1 ./..."
if [ "${INTEGRATION:-0}" = "1" ]; then
  TEST_CMD="$TEST_CMD && go test -race -count=1 -tags=integration ./tests/integration/..."
fi

exec docker run --rm \
  -v "$ROOT:/src" -w /src \
  -v hookflow-gomod:/go/pkg/mod \
  -v hookflow-gobuild:/root/.cache/go-build \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal \
  --add-host=host.docker.internal:host-gateway \
  "$GO_IMAGE" sh -c "$TEST_CMD"
