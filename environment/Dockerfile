# Offline evaluation environment for the Halyard task.
# Build with context = environment/ (the Go module root):
#   docker build -t halyard-env environment/
# Run with the frozen 4-core / 2 GiB / no-network limits:
#   docker run --rm --cpus=4 --memory=2g --network=none \
#       -v "$PWD:/work" -w /work halyard-env make eval ARM=reference
FROM golang:1.24-bookworm

ENV GOTOOLCHAIN=local \
    GOPROXY=off \
    GOFLAGS= \
    GOMAXPROCS=4

# golang:1.24-bookworm ships the Go 1.24 toolchain (go, gofmt, go vet) and gcc,
# which the race detector needs. Verify the toolchain is complete at build time.
RUN set -eu; \
    go version; \
    test -x "$(go env GOROOT)/bin/gofmt"; \
    command -v gcc >/dev/null; \
    go env GOROOT

WORKDIR /src
COPY . /src
