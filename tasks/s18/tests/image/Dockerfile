ARG BASE_IMAGE=infracraftbench-build:dev
FROM ${BASE_IMAGE}
ENV PATH=/opt/infracraftbench/torch-venv/bin:/usr/local/go/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
RUN python3 -m venv /opt/infracraftbench/torch-venv && \
    python -m pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu 'torch==2.6.0+cpu' && \
    python -m pip install --no-cache-dir 'numpy==2.2.6' 'safetensors==0.5.3' 'PyYAML==6.0.2' 'jsonschema==4.23.0'
COPY corpus.py /opt/infracraftbench/s18-corpus.py
ARG BASE_ID
RUN python /opt/infracraftbench/s18-corpus.py "$BASE_ID"
