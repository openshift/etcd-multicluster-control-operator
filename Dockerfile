# Build the manager binary on Red Hat Hardened Images so the operator is
# FIPS-capable from this step forward (#14, ADR-0033). The builder carries
# the certified Go FIPS 140-3 module (GOFIPS140=certified) and CGO_ENABLED=1;
# cmd/main.go declares //go:debug fips140=on so the mode is on at process
# start, and the operator refuses to run when it is not (--require-fips).
#
# Override BASE_IMAGE to build from another registry or mirror, e.g.
#   make docker-build IMG=<img> BASE_IMAGE=<mirror>/hi/go:1.26-fips-builder
ARG BASE_IMAGE=registry.access.redhat.com/hi/go:1.26-fips-builder
# Runtime: glibc plus the validated OpenSSL FIPS provider
# (hi/core-runtime *-openssl-fips, never hi/static). Its default Cmd is
# /bin/bash, so the entrypoint is explicit. USER 65532 is the image's own
# nonroot user and matches the distroless base this replaced.
ARG RUNTIME_IMAGE=registry.access.redhat.com/hi/core-runtime:2-openssl-fips
FROM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

# Pin the FIPS mechanism explicitly instead of inheriting the base image's
# default: the certified module is what makes crypto FIPS 140-3 compliant
# (ADR-0033). CGO must stay on for it, so the base image's CGO_ENABLED=1 is
# a requirement, not an accident.
ENV GOFIPS140=certified

WORKDIR /workspace
# Copy the Go Modules manifests and the vendored dependencies. The member
# module (etcd-multicluster-member-operator) is consumed through a local
# filesystem replace + vendor/ — the sibling repo is not part of this
# build context, so there is nothing to download.
COPY go.mod go.mod
COPY go.sum go.sum
COPY vendor/ vendor/

# Copy the Go source (relies on .dockerignore to filter)
COPY . .

# Provenance in the build log: toolchain, FIPS module version, cgo state.
RUN go env GOVERSION GOFIPS140 CGO_ENABLED GOEXPERIMENT

# Build
# CGO_ENABLED=1 is deliberate: a dynamic binary links the runtime image's
# glibc and takes crypto through the certified Go FIPS 140-3 module. A
# static (CGO_ENABLED=0) build cannot be FIPS-capable, which is why the
# runtime base is hi/core-runtime and not hi/static.
# the GOARCH has no default value to allow the binary to be built according to the host where the command
# was called. For example, if we call make docker-build in a local env which has the Apple Silicon M1 SO
# the docker BUILDPLATFORM arg will be linux/arm64 when for Apple x86 it will be linux/amd64. Therefore,
# by leaving it empty we can ensure that the container and binary shipped on it will have the same platform.
RUN CGO_ENABLED=1 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -o manager cmd/main.go

# Runtime: glibc plus the validated OpenSSL FIPS provider
# (hi/core-runtime *-openssl-fips, never hi/static). Its default Cmd is
# /bin/bash, so the entrypoint is explicit. USER 65532 is the image's own
# nonroot user and matches the distroless base this replaced.
FROM ${RUNTIME_IMAGE}
WORKDIR /
COPY --from=builder /workspace/manager .
# Belt to the //go:debug braces: a GODEBUG in the pod environment can turn
# FIPS mode off, so the image sets it as well and --require-fips (default
# true) makes the operator fail closed if the mode is still off.
ENV GODEBUG=fips140=on
USER 65532:65532

ENTRYPOINT ["/manager"]
