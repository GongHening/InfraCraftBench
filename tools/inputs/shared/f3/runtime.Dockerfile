# F3 runtime image: the frozen interpreter, the corpus and the runtime lock of the F3 training tasks.
# F3-D2 runs a submission in it (builder and platform containers) and builds its evaluator image on it
# (tasks/f3-d2/tests/image/evaluator.Dockerfile).
#
# Ubuntu 24.04 with
#   /opt/infracraftbench/f3rt/       the frozen F3 interpreter: Python 3.13 (python/), a venv with the pinned
#                                torch, numpy and safetensors wheels (venv/), and the wheels themselves
#                                (wheels/), which the runtime lock is checked against
#   /opt/infracraftbench/torch-venv  the contract path of that interpreter (a link to f3rt/venv)
#   /datasets/corpus-v1          corpus-v1, rebuilt from the pinned Project Gutenberg texts
#   /opt/idd/runtime-lock.json   the f3-runtime-v1 lock of the two
# Apart from the corpus and lock helpers copied below, no repository file enters this image.
#
# Build it with the repository root as context:
#
#   docker build --file shared/f3/runtime.Dockerfile \
#       --build-arg BASE_IMAGE="$(sed -n 's/^BASE_IMAGE=//p' shared/pins.env)" --tag f3-runtime .
#
# Every download is pinned in shared/pins.env and checked by shared/f3/fetch.sh. A rebuilt image has a
# new image ID, and its lock a new image_digest: a task that pins the published image has to pin the new
# one and verify its reference again.
ARG BASE_IMAGE
FROM ${BASE_IMAGE} AS base
ENV DEBIAN_FRONTEND=noninteractive LANG=C.UTF-8 LC_ALL=C.UTF-8
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl xz-utils python3 rsync \
 && rm -rf /var/lib/apt/lists/* \
 && (userdel --remove ubuntu 2>/dev/null || true)
COPY shared/pins.env shared/f3/fetch.sh /opt/infracraftbench/build/
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    sh /opt/infracraftbench/build/fetch.sh "$UV_URL" "$UV_SHA256" /tmp/uv.tar.gz; \
    tar -xzf /tmp/uv.tar.gz -C /usr/local/bin --strip-components=1 uv-x86_64-unknown-linux-gnu/uv; \
    rm /tmp/uv.tar.gz; \
    uv --version
ENV UV_NO_CACHE=1 UV_PYTHON_BIN_DIR=/tmp/uv-python-bin

# The frozen interpreter: the pinned CPython build, a venv with the three locked wheels and the exact
# versions of the rest (shared/f3/runtime-requirements.txt).
FROM base AS frozen
COPY shared/f3/runtime-requirements.txt /opt/infracraftbench/build/
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    rt=/opt/infracraftbench/f3rt; mkdir -p "$rt/wheels"; \
    sh /opt/infracraftbench/build/fetch.sh "$TORCH_URL" "$TORCH_SHA256" "$rt/wheels/$TORCH_WHEEL"; \
    sh /opt/infracraftbench/build/fetch.sh "$NUMPY_URL" "$NUMPY_SHA256" "$rt/wheels/$NUMPY_WHEEL"; \
    sh /opt/infracraftbench/build/fetch.sh "$SAFETENSORS_URL" "$SAFETENSORS_SHA256" "$rt/wheels/$SAFETENSORS_WHEEL"; \
    UV_PYTHON_INSTALL_DIR="$rt/python" uv python install "$F3_PYTHON_VERSION"; \
    py="$rt/python/cpython-$F3_PYTHON_VERSION-linux-x86_64-gnu/bin/python3"; \
    test -x "$py"; \
    uv venv --python "$py" "$rt/venv"; \
    uv pip install --python "$rt/venv/bin/python" \
        "$rt/wheels/$TORCH_WHEEL" "$rt/wheels/$NUMPY_WHEEL" "$rt/wheels/$SAFETENSORS_WHEEL" \
        -r /opt/infracraftbench/build/runtime-requirements.txt; \
    "$rt/venv/bin/python" -I -B -c "import torch, numpy, safetensors, yaml, jsonschema; print('frozen interpreter: torch', torch.__version__, 'numpy', numpy.__version__)"

# corpus-v1 from the pinned texts. Needs the network (rsync to the Project Gutenberg mirror, HTTPS as the
# fallback). CB_CORPUS_STRICT=0 builds it even when some pinned texts are missing or changed upstream.
FROM base AS corpus
COPY shared/corpus/ /opt/corpus/
COPY shared/cbtools/runtime/f3/corpus.py /opt/corpus/f3corpus.py
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    UV_PYTHON_INSTALL_DIR=/opt/corpus/python uv python install "$F3_PYTHON_VERSION"; \
    uv venv --python "/opt/corpus/python/cpython-$F3_PYTHON_VERSION-linux-x86_64-gnu/bin/python3" /opt/corpus/venv; \
    uv pip install --python /opt/corpus/venv/bin/python -r /opt/corpus/requirements.txt
ARG CB_CORPUS_STRICT=1
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    mkdir -p /datasets; \
    /opt/corpus/venv/bin/python -B /opt/corpus/build.py --pin /opt/corpus/corpus-v1.pin \
        --out /datasets/corpus-v1 --cache /tmp/corpus-cache --rsync "$CORPUS_RSYNC" \
        --expect-manifest "$CORPUS_MANIFEST_SHA256" --strict "$CB_CORPUS_STRICT"; \
    rm -rf /tmp/corpus-cache

FROM base AS runtime
COPY --from=frozen /opt/infracraftbench/f3rt /opt/infracraftbench/f3rt
COPY --from=corpus /datasets/ /datasets/
COPY shared/cbtools/runtime/f3/assets.py /opt/infracraftbench/build/f3assets.py
COPY shared/f3/write-lock.py /opt/infracraftbench/build/write-lock.py
RUN set -eu; \
    python3 -B /opt/infracraftbench/build/write-lock.py --assets /opt/infracraftbench/build/f3assets.py \
        --runtime /opt/infracraftbench/f3rt --corpus /datasets/corpus-v1 --out /opt/idd/runtime-lock.json; \
    ln -s /opt/infracraftbench/f3rt/venv /opt/infracraftbench/torch-venv
LABEL org.infracraftbench.image="runtime"
