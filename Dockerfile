# One Dockerfile builds any Relay binary: pass --build-arg CMD=api|worker|mockllm.
# Phase 8 hardens this for production; the structure stays the same.

# ---- Stage 1: build ----------------------------------------------------------
FROM golang:1.27-alpine AS build
WORKDIR /src

# Copy only go.mod/go.sum first so the dependency download is cached as its
# own layer and only re-runs when dependencies change, not on every edit.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG CMD
# CGO_ENABLED=0 builds a fully static binary that needs no C libraries.
# -ldflags="-s -w" strips debug symbols to shrink the binary.
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/app ./cmd/${CMD}

# ---- Stage 2: run ------------------------------------------------------------
# distroless/static has no shell or package manager, just enough to run a
# static binary, which leaves an attacker very little to work with.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
# Run as an unprivileged user, never root.
USER nonroot:nonroot
ENTRYPOINT ["/app"]
