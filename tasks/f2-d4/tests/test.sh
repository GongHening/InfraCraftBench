#!/usr/bin/env bash
# Grade a submission of F2-D4, or without --submission the bundled reference.
#   test.sh --repo CHECKOUT --out NEW_DIR [--submission DIR]
# CB_F2_VENDOR names the vendor tree of Go modules (asset image f2-vendor-30596c1c of task.toml).
# This adapter builds its observer program with it, and the bundled reference is built with it.
# CB_F2_NATIVE_CACHE names the kit's prebuilt tools and simulator; without it they are built here, with
# network access. The adapter writes into NEW_DIR, into a work directory next to it (or below
# CB_F2_WORK_ROOT) and into a scratch directory for device sockets (below CB_F2_SCRATCH_ROOT, or next to
# NEW_DIR). It writes nothing into the checkout.
# Exit status: 0 every check passed, 1 a check failed, 2 no check failed and some were not observed, each
# with NEW_DIR/result.json; 3 this host or its grading assets cannot grade the task. Then the submission
# was not touched, there is no result.json, and the last line of the output says what is missing.
set -euo pipefail

adapter=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
repo=
out=
submission=
while (($#)); do
    case "$1" in
        --repo) repo=$(realpath "$2"); shift 2 ;;
        --out) out=$(realpath -m "$2"); shift 2 ;;
        --submission) submission=$(realpath "$2"); shift 2 ;;
        *) printf 'Unexpected argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
if [[ -z "$repo" || -z "$out" ]]; then
    echo 'Usage: test.sh --repo PATH --out PATH [--submission PATH]' >&2
    exit 2
fi
: "${CB_SINGLE_HOST_RUN:=f2d4-$(date +%s)-$$}"
: "${CB_DOCKER:=docker}"
read -r -a engine <<< "$CB_DOCKER"
mkdir -p "$out"
if [[ -e "$out/result.json" ]]; then
    echo 'Output already contains a terminal result.' >&2
    exit 2
fi
step=
finish() {
    local rc=$?
    ((rc != 0)) || return 0
    [[ ! -s ${log:-} ]] || tail -n 20 "$log" >&2
    printf 'F2-D4 cannot be graded here: %s\n' "$step" >&2
    exit 3
}
trap finish EXIT
unfit() { step=$1; exit 3; }
# The Go modules are not in the repository. The observer program below is built with `go build -mod=vendor`
# without network access, and so is the bundled reference by its deploy.sh. Both take the modules from
# the vendor tree that the launcher unpacks from the asset image. Nothing is added to a submission.
if [[ -z ${CB_F2_VENDOR:-} ]]; then
    unfit 'CB_F2_VENDOR is not set; grading needs the vendor tree of Go modules'
fi
if [[ ! -f $CB_F2_VENDOR/modules.txt ]]; then
    unfit "CB_F2_VENDOR=$CB_F2_VENDOR is not a Go vendor tree: it has no modules.txt"
fi
vendor=$(realpath "$CB_F2_VENDOR")
step='a work directory next to --out (or below CB_F2_WORK_ROOT) and one below CB_F2_SCRATCH_ROOT cannot be created'
work=$(mktemp -d "${CB_F2_WORK_ROOT:-$(dirname "$out")}/f2d4.XXXXXX")
export CB_SINGLE_HOST_RUN CB_DOCKER
scratch=$(mktemp -d "${CB_F2_SCRATCH_ROOT:-$(dirname "$out")}/s.XXXXXX")
if (( ${#scratch} > 52 )); then
    unfit "$scratch is too long for the Unix sockets of the devices; set CB_F2_SCRATCH_ROOT to a short path"
fi
chmod 755 "$work" "$scratch"
py=${CB_F2_PYTHON:-python3}
if ! command -v "$py" >/dev/null; then
    unfit "there is no Python interpreter $py"
fi
# The task imports its own checks directly. Build the simulator in a private copy.
step='the grading sources cannot be staged in the work directory'
log=
source="$work/source"
mkdir -p "$source/infrastructure"
cp -a "$repo/infrastructure/"{cbtools,simaccel,Makefile,go.mod,go.sum} "$source/infrastructure/"
mkdir -p "$source/infrastructure/internal" "$source/infrastructure/fault-injection"
cp -a "$repo/infrastructure/internal/clockskew" "$source/infrastructure/internal/"
cp -a "$repo/infrastructure/fault-injection/idnode" "$source/infrastructure/fault-injection/"
sim=infrastructure/simaccel
mkdir -p "$source/$sim/daemon/cmd/f2-phase-watch"
cp "$adapter/tools/watch.go" "$source/$sim/daemon/cmd/f2-phase-watch/main.go"
# The vendor tree is staged outside the Go modules; the build below links it into the simulator's module.
cp -a "$vendor" "$source/vendor"
build_runtime=1
network_args=()
if [[ -n ${CB_F2_NATIVE_CACHE:-} ]]; then
    build_runtime=0
    network_args=(--network none)
    # The kit holds the build output of a staged tree in the layout the repository had when the kit was
    # made: the node agent in build/bin/, the simulator in the directory named in the next line. The files
    # go to the places the same builds have in the present layout.
    cached_sim=tasks/F2-inference/simaccel
    mkdir -p "$source/infrastructure/build/bin"
    cp -a "$CB_F2_NATIVE_CACHE/build/bin/idnode" "$source/infrastructure/build/bin/"
    for target in daemon/bin oracle/build simtok/build client/build; do
        mkdir -p "$source/$sim/$target"
        cp -a "$CB_F2_NATIVE_CACHE/$cached_sim/$target/." "$source/$sim/$target/"
    done
fi
mkdir -p "$work/go-cache"
step='the observer program or the simulator does not build (runtime-build.log)'
log="$out/runtime-build.log"
"${engine[@]}" run --rm "${network_args[@]}" --label "org.infracraftbench.run=$CB_SINGLE_HOST_RUN" \
    --label org.infracraftbench.role=preflight --cpus 6 --memory 8g --pids-limit 256 \
    --user "$(id -u):$(id -g)" -e "CB_F2_BUILD_RUNTIME=$build_runtime" \
    -e GOCACHE=/cache/build -e GOMODCACHE=/cache/mod -e GOPATH=/cache/go \
    -v "$source:/source" -v "$work/go-cache:/cache" -w /source \
    "${CB_BUILD_IMAGE:-infracraftbench-build:dev}" bash -ec \
    'if [[ "$CB_F2_BUILD_RUNTIME" == 1 ]]; then make -C infrastructure build-idnode build-simaccel; fi
     cd infrastructure/simaccel/daemon
     ln -s ../../../vendor vendor
     GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go build -mod=vendor -trimpath -buildvcs=false -o bin/f2-phase-watch ./cmd/f2-phase-watch' \
    > "$out/runtime-build.log" 2>&1

step='the runtime cannot be assembled (runtime-assemble.log)'
log="$out/runtime-assemble.log"
env CB_REPO_ROOT="$source" PYTHONPATH="$source/infrastructure" PYTHONDONTWRITEBYTECODE=1 \
    "$py" -B -m cbtools runtime --out "$work/runtime" > "$out/runtime-assemble.log" 2>&1

args=(--out "$out" --work "$work")
if [[ -n ${ICB_PAIR_PROFILE:-} ]]; then
    [[ -z $submission && ${ICB_PAIR_SIDE:-} == reference ]] || exit 2
    args+=(--reference-profile "$ICB_PAIR_PROFILE")
fi
[[ -z "$submission" ]] || args+=(--submission "$submission")
[[ -z ${CB_F2_BOOTSTRAP_TESTS:-} ]] || args+=(--bootstrap "$CB_F2_BOOTSTRAP_TESTS")
[[ -z ${CB_F2_REPLAY_CASES:-} ]] || args+=(--cases "$(realpath "$CB_F2_REPLAY_CASES")")
# Node agents and the simulator's administration socket are owned by the trusted driver.
run_as=()
paired=0
if [[ -v ICB_PAIR_SEED || -v ICB_PAIR_SIDE || -v ICB_PAIR_DIR ]]; then
    paired=1
fi
if [[ "$(id -u)" != 0 ]]; then
    run_as=(sudo -n)
    if ((paired)); then
        # Keep the private seed out of command arguments and sudo logs.
        run_as+=(--preserve-env=ICB_PAIR_SEED,ICB_PAIR_SIDE)
    fi
    step='the grading process needs root, and sudo asks for a password'
    log=
    "${run_as[@]}" true
fi
trap - EXIT
evaluate() {
    "${run_as[@]}" env CB_SINGLE_HOST_RUN="$CB_SINGLE_HOST_RUN" CB_DOCKER="$CB_DOCKER" CB_F2_PAIRED="$paired" \
        CB_REPO_ROOT="$source" CB_IDD_BASE="$scratch" CB_F2_RUNTIME="$work/runtime" CB_F2_VENDOR="$vendor" \
        CB_GRADE_TIMEOUT_S="${CB_GRADE_TIMEOUT_S:-}" \
        PYTHONPATH="$source/infrastructure" PYTHONDONTWRITEBYTECODE=1 \
        "$py" -B "$adapter/evaluate.py" "${args[@]}" "$@"
}
rc=0
evaluate || rc=$?
if [[ ! -s $out/result.json ]]; then
    if [[ ! -e $out/native/app ]]; then
        ((rc == 3)) || echo "F2-D4 cannot be graded here: the host checks ended with status $rc" >&2
        exit 3
    fi
    # The grading process was killed after it had started on the submission. What it recorded counts.
    rc=0
    evaluate --report || rc=$?
fi
exit "$rc"
