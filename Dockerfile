# syntax=docker/dockerfile:1

# ---- build stage ----------------------------------------------------------
# We build BOTH binaries (coordinator + worker) in one image and let the
# compose service decide which one to run via its `command:`. This keeps the
# image build cached once and avoids two near-identical Dockerfiles.
FROM golang:1.22-bookworm AS build

WORKDIR /src

# Copy the module file first so the dependency layer caches independently of
# source changes. We intentionally do NOT ship a go.sum (several transitive
# deps resolve from hosts a locked-down CI may not reach), so we generate it
# here with `go mod tidy`. On a normal network this "just works" and keeps
# `docker compose up --build` a true one-command bringup.
COPY go.mod ./
RUN go mod tidy

# Now copy the rest of the source and build.
COPY . .
RUN go mod tidy

# CGO disabled => fully static binaries. pgx (Postgres) and bbolt (raft-boltdb)
# are pure Go, so we lose nothing and gain a scratch/alpine-friendly artifact.
# -trimpath + -ldflags "-s -w" shrink the binary and strip local paths.
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
        -o /out/coordinator ./cmd/coordinator \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
        -o /out/worker ./cmd/worker

# ---- runtime stage --------------------------------------------------------
# Alpine (not scratch) so we have ca-certificates and a shell for debugging.
# The binaries are static, so musl-vs-glibc is irrelevant here.
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata \
 && adduser -D -u 10001 distqueue \
 && mkdir -p /data/raft \
 && chown -R distqueue:distqueue /data
# Create RAFT_DIR owned by the non-root user *in the image*. When compose mounts
# a fresh, empty named volume (raft1/2/3) at /data/raft, Docker initializes it
# from this path and preserves its ownership — so the unprivileged process can
# write its BoltDB files. Without this the volume mounts root-owned and the
# coordinator dies with "permission denied" creating raft-log.bolt.
USER distqueue

COPY --from=build /out/coordinator /usr/local/bin/coordinator
COPY --from=build /out/worker /usr/local/bin/worker

# Default to the coordinator, but use CMD (not ENTRYPOINT) so a compose service
# can fully REPLACE it with `command: ["/usr/local/bin/worker"]`. With an
# ENTRYPOINT, a service's command is appended as args instead of replacing it,
# which would (and did) run the worker containers as coordinators.
CMD ["/usr/local/bin/coordinator"]