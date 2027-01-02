#!/usr/bin/env bash
# Grade a submission of S11, or without --submission the bundled reference.
#   test.sh --repo CHECKOUT --out NEW_DIR [--submission DIR]
# CB_F2_VENDOR names the vendor tree of Go modules that the simulator daemon is built with (asset image
# f2-vendor-30596c1c of task.toml). CB_S11_STORAGE names the directory for the run's scratch
# volume (default /dev/shm), CB_S11_BUILD_IMAGE and CB_S11_NODE_IMAGE override the default images.
# The adapter writes into NEW_DIR and into the scratch volume, which it removes at the end. It writes
# nothing into the checkout.
# Exit 0 PASS, 1 FAIL, 2 otherwise, with result.json. Exit 3 means that the host cannot grade: it is only
# used before anything of the submission is read, leaves no result.json, and the last line names the reason.
set -euo pipefail
# Keep the supervisor's pair input out of Docker environment variables and command lines.
pair_seed=${ICB_PAIR_SEED:-}
unset ICB_PAIR_SEED
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
task_dir=$(dirname -- "$here")
repo= output= submission=
while (( $# )); do
    case "$1" in
        --repo) repo=$(realpath "$2"); shift 2 ;;
        --out) output=$(realpath -m "$2"); shift 2 ;;
        --submission) submission=$(realpath "$2"); shift 2 ;;
        *) printf 'Unexpected argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
: "${repo:?--repo is required}" "${output:?--out is required}"
umask 022
mkdir -p "$output"
if [[ -e "$output/result.json" || -e "$output/runner.log" ]]; then
    printf 'An earlier invocation already owns %s\n' "$output" >&2
    exit 2
fi
export CB_SINGLE_HOST_RUN="${CB_SINGLE_HOST_RUN:-s11-$(date +%s)-$$}"
read -ra engine <<< "${CB_DOCKER:-docker}"
storage="${CB_S11_STORAGE:-/dev/shm}"
build_image="${CB_S11_BUILD_IMAGE:-infracraftbench-toolchain:dev}"
node_image="${CB_S11_NODE_IMAGE:-infracraftbench-s11-node:dev}"
label="org.infracraftbench.run=$CB_SINGLE_HOST_RUN"
# The supervisor signals the whole process group at its deadline. The log pipe must outlive the results.
exec > >(trap '' TERM INT; exec tee "$output/runner.log") 2>&1
unfit() {
    printf 'S11 cannot be graded on this host: %s\n' "$*"
    exit 3
}
if [[ "$(id -u)" -eq 0 ]]; then elevate=(); else elevate=(sudo -n); fi
# Root owns the top-level tmpfs name for the entire invocation. An SSH
# user's transient IPC directory can be removed at session teardown.
scratch=$("${elevate[@]}" mktemp -d "$storage/cbs11.XXXXXXXX") ||
    unfit "no scratch directory can be created as root in $storage"
events_pid=
process_tree() {
    local child
    printf '%s\n' "$1"
    for child in $(pgrep -P "$1" || true); do process_tree "$child"; done
}
stop_events() {
    # With CB_DOCKER='sudo -n docker' the follower is a sudo process, and sudo
    # does not relay signals sent from its command's own process group. Signal
    # every process below the follower directly and never wait unboundedly.
    # Bash's kill succeeds when any one target was signalled, so try each
    # process on its own before elevating.
    local pid=$1 signal state attempt target
    local -a targets
    for signal in TERM KILL; do
        mapfile -t targets < <(process_tree "$pid")
        for target in "${targets[@]}"; do
            kill -s "$signal" "$target" 2>/dev/null ||
                "${elevate[@]}" kill -s "$signal" "$target" 2>/dev/null || true
        done
        for attempt in {1..50}; do
            state=$(ps -o stat= -p "$pid" || true)
            if [[ -z "$state" || "$state" == Z* ]]; then
                wait "$pid" 2>/dev/null || true
                return 0
            fi
            sleep 0.2
        done
    done
    printf 'The Docker events follower %s did not exit\n' "$pid" >&2
}
cleanup() {
    local rc=$? terminal=clean
    trap - EXIT INT TERM
    if (( rc == 3 )); then
        if [[ -n "$events_pid" ]]; then stop_events "$events_pid" > /dev/null 2>&1 || true; fi
        "${elevate[@]}" rm -rf -- "$scratch" > /dev/null 2>&1 || true
        exit 3
    fi
    if [[ -n "$events_pid" ]]; then
        stop_events "$events_pid" || true
    fi
    if ! "${engine[@]}" ps -aq --filter "label=$label" > "$output/leftover-containers.txt" ||
       ! "${engine[@]}" network ls -q --filter "label=$label" > "$output/leftover-networks.txt"; then
        terminal=unknown
    elif [[ -s "$output/leftover-containers.txt" || -s "$output/leftover-networks.txt" ]]; then
        terminal=dirty
        xargs -r "${engine[@]}" rm -f < "$output/leftover-containers.txt" || true
        xargs -r "${engine[@]}" network rm < "$output/leftover-networks.txt" || true
    fi
    if ! "${elevate[@]}" rm -rf -- "$scratch"; then terminal=dirty; fi
    python3 "$here/terminal.py" "$here/profile.json" "$output" "$terminal" "$rc"
    exit $?
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
# The Go modules that the simulator daemon and the node agent are built with are not in the repository.
# The launcher unpacks them from the asset image and names the tree in CB_F2_VENDOR. Every run builds the
# simulator, so the tree is needed with and without --submission. Nothing of it reaches a submission.
if [[ -z ${CB_F2_VENDOR:-} ]]; then
    unfit "CB_F2_VENDOR is not set, it must name the vendor tree of Go modules"
fi
if [[ ! -f $CB_F2_VENDOR/modules.txt ]]; then
    unfit "CB_F2_VENDOR=$CB_F2_VENDOR is not a Go vendor tree, it has no modules.txt"
fi
docker_endpoint=${DOCKER_HOST:-unix:///var/run/docker.sock}
if [[ "$docker_endpoint" != unix:///* ]]; then
    unfit "the Docker engine must be reached through a local Unix socket, not $docker_endpoint"
fi
if ! docker_program=$(command -v docker) || ! "${engine[@]}" version > "$output/docker-version.txt" 2>&1; then
    unfit "the Docker engine does not answer"
fi
"${engine[@]}" events --filter "label=$label" --format '{{json .}}' > "$output/docker-events.jsonl" &
events_pid=$!
free_storage=$(df -B1 --output=avail "$scratch" | tail -1)
if (( free_storage < 12*1024*1024*1024 )); then
    unfit "12 GiB must be free in the storage volume $storage"
fi
# The evaluator container gets its own copy of the Docker CLI from the scratch
# volume. The engine resolves a bind-mount source on the Docker host, and the
# path of this script's CLI need not exist there (a grader image carries its own).
docker_cli="$scratch/bin/docker"
if ! { "${elevate[@]}" chmod 0755 "$scratch" &&
       "${elevate[@]}" install -d -o "$(id -u)" -g "$(id -g)" "$scratch/runtime" "$scratch/grading" &&
       "${elevate[@]}" mkdir "$scratch/w" &&
       "${elevate[@]}" install -D -m 0755 "$(realpath "$docker_program")" "$docker_cli"; }; then
    unfit "the scratch directory $scratch cannot be prepared"
fi
if ! "$here/prepare-evaluator" "$scratch/grading" > "$output/evaluator-overlay.log" 2>&1; then
    unfit "the grading sources could not be prepared, see evaluator-overlay.log"
fi
if [[ -z "${CB_S11_BUILD_IMAGE:-}" ]] && ! "${engine[@]}" image inspect "$build_image" >/dev/null 2>&1; then
    build_image=infracraftbench-build:dev
fi
if [[ -z "${CB_S11_NODE_IMAGE:-}" ]] && ! "${engine[@]}" image inspect "$node_image" >/dev/null 2>&1; then
    node_image=$build_image
fi
for img in "$build_image" "$node_image"; do
    "${engine[@]}" image inspect --format '{{.Id}}' "$img" >> "$output/images.txt" 2>/dev/null ||
        unfit "Docker image $img is not present"
done
if ! missing=$("${engine[@]}" run --rm --network none --label "$label" --label org.infracraftbench.role=preflight \
        --read-only --cap-drop ALL --security-opt no-new-privileges -v "$here/preflight.py:/preflight.py:ro" \
        "$build_image" python3 -B /preflight.py 2>&1); then
    unfit "$(tr '\n' ' ' <<< "$missing")"
fi

boot="$scratch/runtime"
build_runtime() {
    rm -rf -- "$boot"/*
    mkdir -p "$boot/simaccel/daemon/vendor" "$boot/tools/cmd" "$boot/tools/internal"
    cp -a "$repo/infrastructure/simaccel/." "$boot/simaccel/"
    cp -a "$CB_F2_VENDOR/." "$boot/simaccel/daemon/vendor/"
    cp -a "$repo/infrastructure/fault-injection/idnode" "$boot/tools/cmd/"
    cp -a "$repo/infrastructure/internal/clockskew" "$boot/tools/internal/"
    "${engine[@]}" run --rm --network none --label "$label" --label org.infracraftbench.role=runtime-builder \
        --pids-limit 512 --memory 6g --cpus 4 --cap-drop ALL --security-opt no-new-privileges \
        --user "$(id -u):$(id -g)" -v "$boot:/runtime" -v "$here/build-runtime:/build-runtime:ro" -v "$here/vendor:/runtime-extra:ro" \
        -v "$here/evaluator/deadline_send.c:/deadline_send.c:ro" "$build_image" bash -c '
            set -e
            bash /build-runtime
            cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared /deadline_send.c -o /runtime/deadline_send.so
        ' >> "$output/runtime-build.log" 2>&1
}
# The simulator is the evaluator's own program, so a failed build may be repeated once.
if ! build_runtime && ! build_runtime; then
    printf 'The simulator could not be built, see runtime-build.log\n'
    exit 2
fi
(
    cd -- "$boot"
    sha256sum idnode simaccel/daemon/bin/{simfabric,simaccel-daemon,simaccel-control,simaccel-mkstore} \
        simaccel/client/build/libsimaccel.so simaccel/oracle/build/{libsimaccel,libsimtok}.so \
        simaccel/simtok/vocab/simtok-v0.merges
) > "$output/runtime.sha256"
export CB_REPO_ROOT="$repo" PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$repo/infrastructure:$scratch/grading:$scratch/grading/driver"
export SIMACCEL_LIB="$boot/simaccel/oracle/build/libsimaccel.so"
export SIMTOK_LIB="$boot/simaccel/oracle/build/libsimtok.so"
export SIMACCEL_VOCAB="$boot/simaccel/simtok/vocab/simtok-v0.merges"
export SIMACCEL_SIMTOK_DIR="$boot/simaccel/simtok/python"
submission_args=()
submission_mount=()
if [[ -n "$submission" ]]; then
    submission_args=(--submission "$submission")
    submission_mount=(--mount "type=bind,src=$submission,dst=$submission,readonly")
fi
docker_socket=${docker_endpoint#unix://}
if [[ -n "$pair_seed" ]]; then
    (umask 077; printf '%s' "$pair_seed" > "$scratch/grading/pair-seed")
    unset pair_seed
fi
evaluator="cbs11-eval-$(printf '%s' "$CB_SINGLE_HOST_RUN" | sha256sum | cut -c1-12)"
# Bash runs a trap only between commands: in the background the container does not delay the TERM trap,
# which keeps the results that evaluate.py has already saved.
"${engine[@]}" run --rm --init --network host --pid host --read-only --user 0:0 --name "$evaluator" \
    --label "$label" --label org.infracraftbench.role=evaluator --memory 16g --memory-swap 16g --pids-limit 1024 \
    --tmpfs /tmp:rw,nosuid,nodev,size=512m,mode=1777 \
    -v "$docker_socket:/var/run/docker.sock" -v "$docker_cli:/usr/local/bin/docker:ro" \
    -v "$repo:$repo:ro" -v "$task_dir:$task_dir:ro" -v "$output:$output" -v "$scratch:$scratch" \
    -e CB_DOCKER=docker -e "CB_S11_EVALUATOR=$evaluator" -e "CB_SINGLE_HOST_RUN=$CB_SINGLE_HOST_RUN" -e "CB_REPO_ROOT=$CB_REPO_ROOT" \
    -e "PYTHONDONTWRITEBYTECODE=$PYTHONDONTWRITEBYTECODE" -e "PYTHONPATH=$PYTHONPATH" \
    -e "CB_S11_DEADLINE_SEND=$boot/deadline_send.so" \
    -e "SIMACCEL_LIB=$SIMACCEL_LIB" -e "SIMTOK_LIB=$SIMTOK_LIB" \
    -e "SIMACCEL_VOCAB=$SIMACCEL_VOCAB" -e "SIMACCEL_SIMTOK_DIR=$SIMACCEL_SIMTOK_DIR" \
    "${submission_mount[@]}" \
    "$build_image" python3 -B "$here/evaluate.py" --out "$output" --scratch "$scratch" \
    --build-image "$build_image" --node-image "$node_image" --uid "$(id -u)" --gid "$(id -g)" \
    "${submission_args[@]}" &
wait $!
