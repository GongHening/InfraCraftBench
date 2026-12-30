# Build and node image of F1-D4 for a host without the published one. ./prepare builds it under the name
# that CB_F1_D4_IMAGE gives (default infracraftbench-f1-d4:single-host-v1) when no image of that name exists.
# The submission's `deploy.sh build` runs in a container of this image, and the five nodes and the
# deployer start from it. The published image f1-d4-image-0fe2f683 (images/catalog.toml) was not built from
# this file; ../../README.md says how it was made.
ARG GO_IMAGE=golang:1.27.2-bookworm
FROM ${GO_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 curl ca-certificates procps iproute2 tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 1000 --no-create-home --home-dir /tmp sut
ENV GOTOOLCHAIN=local GOPROXY=off
