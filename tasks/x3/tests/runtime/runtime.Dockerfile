ARG PYTHON_IMAGE
FROM ${PYTHON_IMAGE} AS wheels
RUN python3 -m pip download --only-binary=:all: --no-deps --dest /wheels --index-url https://download.pytorch.org/whl/cpu 'torch==2.6.0+cpu' \
 && python3 -m pip download --only-binary=:all: --dest /wheels /wheels/torch*.whl 'numpy==2.2.6' 'safetensors==0.5.3'

FROM ${PYTHON_IMAGE}
COPY --from=wheels /wheels /opt/x3/wheels
COPY node/bin/node /usr/local/bin/node
RUN python3 -m pip install --no-cache-dir --no-index --find-links /opt/x3/wheels 'torch==2.6.0+cpu' 'numpy==2.2.6' 'safetensors==0.5.3' \
 && python3 -c 'import numpy, torch, safetensors; print(torch.__version__, numpy.__version__, safetensors.__version__)' \
 && node --version
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
