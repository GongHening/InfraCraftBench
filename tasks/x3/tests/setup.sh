#!/bin/bash
set -euo pipefail

out=$1
assets=$2
tests=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
mkdir -p "$out/home/.kube"
export HOME="$out/home" KUBECONFIG="$out/home/.kube/config"
(cd "$assets" && sha256sum --strict --check "$tests/tool-sha256.txt") || unfit 'kind or kubectl in CB_X3_ASSETS differs from tool-sha256.txt'
export CB_X3_REAL_DOCKER="$(command -v docker)"
export PATH="$tests:$assets/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PYTHONPATH="$assets/python:$tests/driver"
export CB_X3_KIND_IMAGE="$(cat "$tests/kind-image.txt")"
export CB_X3_KIND_NODE_TAG=cbx3-node:v1.30.4
export CB_X3_IMAGE_EVIDENCE="$tests/image-evidence.json"
export CB_X3_RUNTIME_TAG=x3-runtime:dev
export CB_X3_BPFTRACE_IMAGE=cbx3-bpf:trixie
export CB_X3_BPFTRACE_ROOT="$assets"
export CB_X3_PROC_EVENTS=1
export CB_X3_LEGACY_PROC_EVENTS="${CB_X3_LEGACY_PROC_EVENTS:-0}"
export CB_X3_BUILD_CPUS="$(awk '/^Cpus_allowed_list:/{print $2}' /proc/self/status)"
export PYTHONDONTWRITEBYTECODE=1
unset CB_X3_CASES
export CB_X3_SDK_IMAGE=x3-builder:dev2
export CB_X3_SDK_RELAY="$tests/driver/sdk_relay.py"
