#!/usr/bin/env bash
# Stage the actual interpreter, installed dependencies and original locked wheels.
set -euo pipefail
if [[ $# != 6 ]]; then
    echo "usage: $0 immutable-build-image-id interpreter venv wheels output-image-tag staging-directory" >&2
    exit 2
fi
build="$1" interpreter="$2" venv="$3" wheels="$4" tag="$5" stage="$6"
mkdir -p "$stage"/{interpreter,venv,wheels}
cp -a --reflink=auto "$interpreter/." "$stage/interpreter"
cp -a --reflink=auto "$venv/." "$stage/venv"
cp -a --reflink=auto "$wheels/." "$stage/wheels"
cp "$(dirname "$0")/Runtime.Dockerfile" "$stage/Dockerfile"
docker build --build-arg "BUILD_IMAGE=$build" -t "$tag" "$stage"
docker image inspect --format '{{.Id}}' "$tag"
