ARG BUILD_IMAGE
ARG BASE_IMAGE
FROM ${BUILD_IMAGE} AS builder
FROM ${BASE_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends python3 libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /opt/node/bin/node /usr/local/bin/node
COPY --from=builder /opt/infracraftbench/lib/ /opt/infracraftbench/lib/
COPY --from=builder /opt/infracraftbench/share/ /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib LANG=C.UTF-8
