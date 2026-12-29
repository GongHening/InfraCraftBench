#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
cd "$(dirname "$0")"
bundle=$(mktemp -d)
trap 'rm -rf -- "$bundle"' EXIT
mkdir -p bin lib
cp bramble/*.py "$bundle/"
cp -r loader/bramble_loader "$bundle/"
python3 -m zipapp "$bundle" -p '/usr/bin/env python3' -o bin/brambled
cp bin/brambled bin/bramble-origin
cp bin/brambled bin/bramble-controller
cc -std=c99 -O2 -Wall -Wextra -fPIC -shared native/bramble_native.c -o lib/libbramble_native.so
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=loader python3 -c 'from bramble_loader import Loader, LoaderError'
