#!/usr/bin/env bash
# Copy one task and its declared infrastructure from the read-only mounts.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd -P)
cd "$here/../../.."
dest=$1
mkdir -p "$dest"
python3 -B "$here/sources.py" "$2" --files |
    tar --mode='u+rwX,go+rX,go-w' --no-recursion --verbatim-files-from --null -T - -cf - |
    tar -xpf - -C "$dest"
