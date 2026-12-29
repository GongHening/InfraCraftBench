#!/usr/bin/env bash
set -euo pipefail
export PATH="/opt/s13/go/bin:$PATH"
mkdir -p /opt/s13/lib
if ! command -v tsc >/dev/null; then npm install -g typescript@5.6.3; fi
if ! command -v cargo >/dev/null; then
    curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.85.1
    export PATH="/root/.cargo/bin:$PATH"
fi
toolchain=$(GOTOOLCHAIN=go1.27.2 go env GOROOT)
cp -a "$toolchain" /opt/s13/go
export GOTOOLCHAIN=local
sim=/opt/s13/simaccel
make -j4 -C "$sim/client"
make -j4 -C "$sim/daemon"
make -j4 -C "$sim/oracle"
make -j4 -C "$sim/simtok"
cp "$sim/client/build/libsimaccel.so" "$sim/simtok/build/libsimtok.so" /opt/s13/lib/
chmod 0700 "$sim/daemon" "$sim/core" "$sim/oracle"
python3 -m pip install uv==0.9.21
UV_PYTHON_DOWNLOADS=manual UV_PYTHON_INSTALL_DIR=/opt/s13/python uv python install 3.12.12
uv venv --python /opt/s13/python/cpython-3.12.12-linux-x86_64-gnu/bin/python3 /opt/s13/venv
uv pip install --python /opt/s13/venv/bin/python3 jsonschema==4.25.1
uv pip freeze --python /opt/s13/venv/bin/python3
