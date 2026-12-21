# syntax=docker/dockerfile:1
# Builds every Relay binary once, then gives each its own tiny image.
# Pick one with --target, e.g.  docker build --target worker .

# ---- Shared build stage: compiles ALL binaries in one go ---------------------
# Compose builds api, worker, scheduler and mockllm from this file. Because
# they share this stage, Docker compiles the code once instead of four times
# in parallel (which also needs far less memory).
FROM golang:1.27-alpine AS build
WORKDIR /src

# Copy only go.mod/go.sum first so the dependency download is cached as its
# own layer and only re-runs when dependencies change, not on every edit.
COPY go.mod go.sum ./
# A cache mount keeps Go's download and build caches between builds (in CI
# too, via the GitHub Actions cache), without putting them in the image.
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
# CGO_ENABLED=0 builds fully static binaries that need no C libraries.
# -trimpath removes local file paths from the binaries (smaller, and they
# don't reveal the build machine's directory layout).
# -ldflags="-s -w" strips debug symbols to shrink them.
# "./cmd/..." means every package under cmd/; -o /out/ names each binary
# after its folder (/out/api, /out/worker, ...).
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

# ---- Shared runtime base -------------------------------------------------------
# distroless/static has no shell or package manager, just enough to run a
# static binary, which leaves an attacker very little to work with.
# Every image runs as an unprivileged user, never root.
FROM gcr.io/distroless/static-debian12:nonroot AS runtime
# OCI labels: GitHub links images carrying this "source" label to the repo.
LABEL org.opencontainers.image.source="https://github.com/hemampandey/relay" \
      org.opencontainers.image.description="Relay: a distributed task queue for LLM workloads"
USER nonroot:nonroot

# ---- One small image per binary ------------------------------------------------
FROM runtime AS api
COPY --from=build /out/api /app
ENTRYPOINT ["/app"]

FROM runtime AS worker
COPY --from=build /out/worker /app
ENTRYPOINT ["/app"]

FROM runtime AS scheduler
COPY --from=build /out/scheduler /app
ENTRYPOINT ["/app"]

FROM runtime AS mockllm
COPY --from=build /out/mockllm /app
ENTRYPOINT ["/app"]
