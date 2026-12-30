#!/usr/bin/env bash
# Usage: assets/pack.sh [--tar] PREPARED_DIRECTORY LOCAL_IMAGE_TAG
# Use --tar when an environment recipe reads /infracraftbench-assets/assets.tar.gz.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
archive=
if [[ ${1:-} == --tar ]]; then archive=1; shift; fi
if (($# != 2)) || [[ ! -d $1 ]]; then
    echo "usage: assets/pack.sh [--tar] PREPARED_DIRECTORY LOCAL_IMAGE_TAG" >&2
    exit 2
fi
read -r -a engine <<< "${CB_DOCKER:-docker}"
source_dir=$(realpath -- "$1")
context=$source_dir
if [[ -n $archive ]]; then
    context=$(mktemp -d)
    trap 'rm -rf -- "$context"' EXIT
    # Keep top-level names free of a leading ./ for selective tar extraction (X2).
    (cd "$source_dir" && find . -mindepth 1 -maxdepth 1 -printf '%f\0' |
        tar --null --verbatim-files-from -czf "$context/assets.tar.gz" -T -)
fi
"${engine[@]}" build --platform linux/amd64 -f "$here/Dockerfile" --tag "$2" "$context"
