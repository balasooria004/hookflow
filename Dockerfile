# syntax=docker/dockerfile:1

# ---- build ------------------------------------------------------------------
FROM golang:1.26-alpine AS build
WORKDIR /src

# Download modules first so they are cached independently of source changes.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

# ---- runtime ------------------------------------------------------------------
# Distroless static: no shell, no package manager, runs as non-root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/api /usr/local/bin/hookflow-api
COPY --from=build /out/worker /usr/local/bin/hookflow-worker
COPY --from=build /out/migrate /usr/local/bin/hookflow-migrate
COPY --from=build /out/healthcheck /usr/local/bin/hookflow-healthcheck
COPY --from=build /out/receiver /usr/local/bin/hookflow-receiver
COPY --from=build /out/demo-receiver /usr/local/bin/hookflow-demo-receiver
COPY --from=build /out/shopsphere /usr/local/bin/hookflow-shopsphere
COPY --from=build /out/demo /usr/local/bin/hookflow-demo
USER nonroot:nonroot
EXPOSE 8080 9091
ENTRYPOINT ["/usr/local/bin/hookflow-api"]
