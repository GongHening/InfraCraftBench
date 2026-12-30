# Use the runtime's exact toolchain base. Copy its frozen Python environment,
# public corpus and lock without inheriting the disk observer's image layers.
ARG ICB_S18_RUNTIME=docker.io/congraaa/infracraftbench:s18-v1-runtime-cea5e1ac
ARG ICB_BUILD=docker.io/congraaa/infracraftbench:toolchain-1f02c236

FROM ${ICB_S18_RUNTIME} AS runtime
FROM ${ICB_BUILD}
COPY --from=runtime /opt/infracraftbench/torch-venv/ /opt/infracraftbench/torch-venv/
COPY --from=runtime /datasets/corpus-v1/ /datasets/corpus-v1/
COPY --from=runtime /opt/osprey/runtime-lock.json /opt/osprey/runtime-lock.json
ENV PATH=/opt/infracraftbench/torch-venv/bin:/usr/local/go/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
RUN test ! -e /opt/infracraftbench/s18-disk.c && test ! -e /opt/infracraftbench/s18-disk.so && \
    test ! -e /opt/infracraftbench/s18-preload && python -c "import torch, numpy, safetensors"
WORKDIR /app
COPY app/ /app/
