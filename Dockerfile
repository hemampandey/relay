# Builds every Relay binary once, then gives each its own tiny image.
# Pick one with --target, e.g.  docker build --target worker .
# Phase 8 hardens this for production; the structure stays the same.

# ---- Shared build stage: compiles ALL binaries in one go ---------------------
# Compose builds api, worker, scheduler and mockllm from this file. Because
# they share this stage, Docker compiles the code once instead of four times
# in parallel (which also needs far less memory).
FROM golang:1.27-alpine AS build
WORKDIR /src

# Copy only go.mod/go.sum first so the dependency download is cached as its
# own layer and only re-runs when dependencies change, not on every edit.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# CGO_ENABLED=0 builds fully static binaries that need no C libraries.
# -ldflags="-s -w" strips debug symbols to shrink them.
# "./cmd/..." means every package under cmd/; -o /out/ names each binary
# after its folder (/out/api, /out/worker, ...).
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/ ./cmd/...

# ---- One small runtime image per binary --------------------------------------
# distroless/static has no shell or package manager, just enough to run a
# static binary, which leaves an attacker very little to work with.
# Every image runs as an unprivileged user, never root.
FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=build /out/api /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]

FROM gcr.io/distroless/static-debian12:nonroot AS worker
COPY --from=build /out/worker /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]

FROM gcr.io/distroless/static-debian12:nonroot AS scheduler
COPY --from=build /out/scheduler /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]

FROM gcr.io/distroless/static-debian12:nonroot AS mockllm
COPY --from=build /out/mockllm /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
