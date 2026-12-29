# Use the runtime's exact toolchain base. Copy its frozen Python environment,
# public corpus and lock without inheriting the disk observer's image layers.
FROM docker.io/congraaa/infracraftbench@sha256:cea5e1acef44d44561859b1e773fa78f71005d97e75aaf5c6f1b08bf97319a18 AS runtime
FROM docker.io/congraaa/infracraftbench@sha256:1f02c23605d9636a81661571da7f7ad67d6149448b27955a1d16f953cfd7c20b
COPY --from=runtime /opt/infracraftbench/torch-venv/ /opt/infracraftbench/torch-venv/
COPY --from=runtime /datasets/corpus-v1/ /datasets/corpus-v1/
COPY --from=runtime /opt/osprey/runtime-lock.json /opt/osprey/runtime-lock.json
ENV PATH=/opt/infracraftbench/torch-venv/bin:/usr/local/go/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
RUN test ! -e /opt/infracraftbench/s18-disk.c && test ! -e /opt/infracraftbench/s18-disk.so && \
    test ! -e /opt/infracraftbench/s18-preload && python -c "import torch, numpy, safetensors"
WORKDIR /app
COPY app/ /app/
