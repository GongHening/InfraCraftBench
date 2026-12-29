#!/usr/bin/env bash
# Put the reference solution in place: copy its files over the starting tree in /app (or in the
# directory given) and remove the files the reference removes.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
target=${1:-/app}
cp -a "$here/app/." "$target/"
if [[ -f $here/deleted.txt ]]; then
    while IFS= read -r path; do
        [[ -z $path ]] || rm -rf -- "${target:?}/$path"
    done < "$here/deleted.txt"
fi
