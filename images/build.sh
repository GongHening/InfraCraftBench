#!/usr/bin/env bash
# Build a local image. All tasks use the same grader.
#
#   icb build grader|loadgen [TAG]
#   icb build environment TASK [TAG]
#   icb build toolchain|native-node|sdk [TAG]
#   icb build f3-runtime|f3-d2-evaluator [TAG]
#
# CB_DOCKER selects the host engine. Use CB_BUILD_IMAGE or CB_F3D2_RUNTIME_IMAGE
# for the parent of a derived image. See images/README.md for task-specific recipes.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
root=$(cd "$here/.." && pwd -P)
read -r -a engine <<< "${CB_DOCKER:-docker}"
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }
die() { echo "build: $*" >&2; exit 2; }

target=${1:-grader}
if (($#)); then shift; fi
args=()
case "$target" in
    -h|--help) usage; exit 0 ;;
    grader)
        tag=infracraftbench-grader:local
        file="$here/grader/Dockerfile"
        context="$here/grader" ;;
    loadgen)
        tag=infracraftbench-idload:local-v2
        context="$root/infrastructure"
        file="$context/loadgen/Dockerfile" ;;
    environment)
        exec python3 -B "$here/environment.py" "$@" ;;
    toolchain)
        tag=infracraftbench-build:dev
        context="$here/toolchain"
        file="$context/build.Dockerfile" ;;
    native-node|sdk)
        stage=${target#native-}
        tag="infracraftbench-$stage:dev"
        [[ $stage != sdk ]] || tag=infracraftbench-sdk:local
        context="$here/toolchain"
        file="$context/f2-runtime.Dockerfile"
        args=(--target "$stage" --build-arg "BUILD_IMAGE=${CB_BUILD_IMAGE:-infracraftbench-build:dev}") ;;
    f3-runtime)
        tag=infracraftbench-f3-runtime:dev
        context=$root
        file="$here/training/Dockerfile"
        args=(--build-arg "BASE_IMAGE=$(sed -n 's/^BASE_IMAGE=//p' "$here/training/pins.env")") ;;
    f3-d2-evaluator)
        tag=infracraftbench-f3-d2-evaluator:dev
        context=$root
        file="$root/tasks/f3-d2/tests/runtime/evaluator.Dockerfile"
        args=(--build-arg "RUNTIME_IMAGE=${CB_F3D2_RUNTIME_IMAGE:-infracraftbench-f3-runtime:dev}") ;;
    *) die "unknown image $target. See icb build --help" ;;
esac
(($# <= 1)) || die "expected at most one output tag"
exec "${engine[@]}" build --platform linux/amd64 --file "$file" --tag "${1:-$tag}" "${args[@]}" "$context"
