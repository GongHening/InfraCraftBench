#!/usr/bin/env bash
set -euo pipefail

profile_dir=$(cd -- "$(dirname -- "$0")" && pwd)
task_dir=$(dirname -- "$profile_dir")
repo=
out=
submission=
trial_cpus=
trial_options=()
while (( $# )); do
    case "$1" in
        --repo) repo=$(realpath "$2"); shift 2 ;;
        --out) out=$(realpath -m "$2"); shift 2 ;;
        --submission) submission=$(realpath "$2"); shift 2 ;;
        --throughput-trial)
            [[ $2 =~ ^[0-9]+(,[0-9]+){5}$ ]] || exit 2
            trial_cpus=$2
            trial_options=(--throughput-trial)
            shift 2 ;;
        *) printf 'Unknown argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
[[ -d "$repo" && -n "$out" ]] || exit 2
mkdir -p "$out"
if [[ -e "$out/result.json" ]]; then
    printf 'Choose a new output directory.\n' >&2
    exit 2
fi
default_reference=0
if [[ -z "$submission" ]]; then
    default_reference=1
    # The bundled reference is the starting tree with the solution applied. It is assembled further down.
    submission="$out/reference"
fi
evidence="$out/f3-d3-evidence"
mkdir "$evidence"
export CB_SINGLE_HOST_RUN="${CB_SINGLE_HOST_RUN:-f3-d3-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
export CB_DOCKER="${CB_DOCKER:-sudo -n docker}"
export CB_F3_D3_DOCKER_RECEIPT="$evidence/containers.jsonl"
started=0
status=2
raw=
system_root=
step=
finish() {
    trap - EXIT
    if [[ -n "$system_root" ]]; then
        sudo -n rm -rf --one-file-system -- "$system_root" || printf 'Could not remove %s\n' "$system_root" >&2
    fi
    # The rank processes of the independent replay start with -I, so their interpreter ignores
    # PYTHONDONTWRITEBYTECODE and writes bytecode next to the evaluator's copy of the workload, as root.
    # Clean up after the replay so the task directory stays free of generated files.
    local bytecode="$profile_dir/grading/oracle_workload/__pycache__"
    if [[ -d "$bytecode" ]]; then
        sudo -n rm -rf -- "$bytecode" || printf 'Could not remove %s\n' "$bytecode" >&2
    fi
    if [[ $started == 0 ]]; then
        # Exit code 3 and no result.json: the submission was not touched and there is nothing to score.
        [[ -z "$raw" ]] || sudo -n rm -rf --one-file-system -- "$raw" 2> /dev/null || rm -rf -- "$raw"
        printf 'F3-D3 cannot be graded on this host: %s\n' "$step" >&2
        exit 3
    fi
    if [[ -n $trial_cpus ]]; then
        # A trial must never produce a result.json or reach the scoring adapter.
        [[ $status == 0 && -s "$out/throughput.json" &&
           -f "$evidence/containers-remaining.txt" && ! -s "$evidence/containers-remaining.txt" &&
           -f "$evidence/networks-remaining.txt" && ! -s "$evidence/networks-remaining.txt" ]] || exit 2
        exit 0
    fi
    local result_rc=0
    python3 -B "$profile_dir/result.py" "$profile_dir/profile.json" "$out" "$raw" "$status" || result_rc=$?
    exit "$result_rc"
}
trap finish EXIT

# Everything up to started=1 checks the host and the grading assets and prepares what does not depend on
# the submission. $step says what a failure at this point means.
unset CB_F3_D3_CASES
if [[ -n $trial_cpus ]]; then
    # One case pool forces all three world sizes onto the same six cores in plan order.
    CB_F3_D3_CPUSET=$trial_cpus
    CB_F3_D3_CASE_CPUSETS=$trial_cpus
fi
for name in CB_F3_RUNTIME CB_F3_D3_CORPUS CB_F3_D3_SCRATCH CB_F3_D3_IMAGE; do
    step="the environment variable $name is not set"
    [[ -n "${!name:-}" ]]
done
step="CB_F3_D3_SCRATCH must name a directory of the calling user with 40 GiB of free space: $CB_F3_D3_SCRATCH"
scratch=$(realpath "$CB_F3_D3_SCRATCH")
[[ -O "$scratch" && -d "$scratch" && ! -L "$CB_F3_D3_SCRATCH" ]]
[[ $(df --output=avail -B1 "$scratch" | tail -1) -ge 42949672960 ]]
raw=$(mktemp -d "$scratch/${CB_SINGLE_HOST_RUN}.XXXXXXXX")
grader="$profile_dir/grading"
proxy_source="$profile_dir/sharedproxy"
step="the F3 runtime or the corpus is missing: $CB_F3_RUNTIME, $CB_F3_D3_CORPUS"
runtime=$(realpath -e "$CB_F3_RUNTIME")
dataset=$(realpath -e "$CB_F3_D3_CORPUS")
runtime_lock="$runtime/runtime-lock.json"
python="$runtime/venv/bin/python"
[[ -f "$runtime_lock" && -x "$python" ]]
export PYTHONPATH="$profile_dir/python"
export PYTHONDONTWRITEBYTECODE=1
export CB_F3_D3_SHARED_PROXY="$raw/f3-shared-proxy"
# A CPU set that the caller does not name is chosen among the CPUs this program may use: three pools of
# six physical cores for the cases, the first of them also for the set-up, and two further cores for the
# evaluator. host_cpus.py states the rule.
step="a run needs 20 physical CPU cores that this process may use, or CPU sets named in CB_F3_D3_CASE_CPUSETS, CB_F3_D3_CPUSET and CB_F3_D3_EVALUATOR_CPUSET"
if [[ -z ${CB_F3_D3_CPUSET:-} ]]; then
    CB_F3_D3_CPUSET=$(python3 -B "$profile_dir/host_cpus.py" setup)
fi
if [[ -z ${CB_F3_D3_CASE_CPUSETS:-} ]]; then
    CB_F3_D3_CASE_CPUSETS=$(python3 -B "$profile_dir/host_cpus.py" cases)
fi
if [[ -z ${CB_F3_D3_EVALUATOR_CPUSET:-} ]]; then
    CB_F3_D3_EVALUATOR_CPUSET=$(python3 -B "$profile_dir/host_cpus.py" evaluator)
fi
export CB_F3_D3_CPUSET CB_F3_D3_CASE_CPUSETS CB_F3_D3_EVALUATOR_CPUSET
printf '%s\n' "$raw" > "$evidence/raw-directory.txt"
# Record the runtime and the proxy built below for this run.
sha256sum "$runtime_lock" > "$evidence/inputs.sha256"
if [[ "$default_reference" == 1 ]]; then
    step="the bundled reference could not be assembled"
    mkdir "$submission"
    cp -a "$task_dir/environment/app/." "$submission/"
    "$task_dir/solution/solve.sh" "$submission"
fi
step="sudo without a password, the Docker engine or the image $CB_F3_D3_IMAGE is not available"
sudo -n true
read -r -a engine <<< "$CB_DOCKER"
"${engine[@]}" image inspect --format '{{.Id}}' "$CB_F3_D3_IMAGE" > "$evidence/image-id.txt"
# The roles bind this environment's /usr and a few /etc files, and the engine resolves a bind source on
# its own host. Where the engine finds another /usr there (this program runs in a container, such as the
# grader image), the roles get a copy staged in the scratch directory, without set-ID bits and extended
# attributes.
engine_usr=$("${engine[@]}" run --rm --network none --mount type=bind,src=/usr,dst=/cb-usr,readonly \
    --entrypoint stat "$CB_F3_D3_IMAGE" -c %d:%i /cb-usr)
system_name=$(. /etc/os-release 2> /dev/null && printf '%s' "${PRETTY_NAME:-}" || true)
if [[ "$engine_usr" == "$(stat -c %d:%i /usr)" ]]; then
    printf '/usr and /etc of the Docker host (%s)\n' "$system_name" > "$evidence/role-system.txt"
else
    step="the copy of /usr and /etc for the roles could not be staged in $raw"
    system_root="$raw/system"
    sudo -n install -d "$system_root/etc"
    sudo -n cp -a --one-file-system --no-preserve=xattr /usr "$system_root/usr"
    sudo -n find "$system_root/usr" -perm /6000 -exec chmod ug-s {} +
    for name in nsswitch.conf ld.so.cache localtime passwd group; do
        [[ ! -f "/etc/$name" ]] || sudo -n cp -L --preserve=mode,timestamps "/etc/$name" "$system_root/etc/$name"
    done
    printf 'copy of /usr and /etc of the grading environment (%s), staged at %s\n' \
        "$system_name" "$system_root" > "$evidence/role-system.txt"
fi
step="the shared-volume proxy could not be built with ${CB_F3_D3_GO:-go}"
(
    cd -- "$proxy_source"
    GOCACHE="$raw/go-cache" GOTOOLCHAIN=local CGO_ENABLED=0 "${CB_F3_D3_GO:-go}" build -mod=readonly -trimpath -o "$CB_F3_D3_SHARED_PROXY" .
)
sha256sum "$CB_F3_D3_SHARED_PROXY" >> "$evidence/inputs.sha256"
rm -r "$raw/go-cache"

as_evaluator() {
    sudo -n env \
        PYTHONPATH="$PYTHONPATH" PYTHONDONTWRITEBYTECODE=1 \
        CB_SINGLE_HOST_RUN="$CB_SINGLE_HOST_RUN" CB_DOCKER="$CB_DOCKER" \
        CB_F3_D3_IMAGE="$CB_F3_D3_IMAGE" CB_F3_D3_DOCKER_RECEIPT="$CB_F3_D3_DOCKER_RECEIPT" \
        CB_F3_RUNTIME="$runtime" CB_F3_D3_SHARED_PROXY="$CB_F3_D3_SHARED_PROXY" \
        CB_F3_D3_SYSTEM_ROOT="$system_root" \
        CB_F3_D3_CPUSET="$CB_F3_D3_CPUSET" CB_F3_D3_CASE_CPUSETS="$CB_F3_D3_CASE_CPUSETS" \
        taskset -c "$CB_F3_D3_EVALUATOR_CPUSET" "$@"
}
preflight=0
as_evaluator /usr/bin/python3 -B -m multinode.multinode_preflight --grading "$grader" \
    --runtime-lock "$runtime_lock" --dataset "$dataset" --scratch "$raw" > "$evidence/preflight.log" 2>&1 || preflight=$?
if [[ $preflight != 0 ]]; then
    cat "$evidence/preflight.log" >&2
    step=$(tail -1 "$evidence/preflight.log")
    exit 1
fi

# From here on every way out writes result.json.
started=1
set +e
log="$evidence/run.log"
exec > >(tee "$log") 2>&1
printf 'CPU sets: set-up %s, cases %s, evaluator %s\n' \
    "$CB_F3_D3_CPUSET" "$CB_F3_D3_CASE_CPUSETS" "$CB_F3_D3_EVALUATOR_CPUSET"
as_evaluator "$python" -B "$grader/grader.py" \
    --submission "$submission" --out "$raw/grading" --driver "$profile_dir/driver" \
    --runtime-lock "$runtime_lock" --dataset "$dataset" --python "$python" "${trial_options[@]}"
status=$?
keep() {
    if sudo -n test -s "$raw/grading/$1"; then
        sudo -n cat "$raw/grading/$1" > "$evidence/$2"
    fi
}
if [[ -n $trial_cpus && $status == 0 ]]; then
    sudo -n cat "$raw/grading/throughput.json" > "$out/throughput.json" || status=2
else
    keep result.json native-result.json
fi
keep request.json request.json
keep driver.log cases.jsonl
keep capture/coverage.jsonl coverage.jsonl
if sudo -n test -f "$raw/grading/capture/capture.json"; then
    sudo -n sha256sum "$raw/grading/capture/capture.json" > "$evidence/capture.sha256"
fi
"${engine[@]}" ps -aq --filter "label=org.infracraftbench.run=$CB_SINGLE_HOST_RUN" \
    > "$evidence/containers-remaining.txt" || printf 'unknown\n' > "$evidence/containers-remaining.txt"
"${engine[@]}" network ls -q --filter "label=org.infracraftbench.run=$CB_SINGLE_HOST_RUN" \
    > "$evidence/networks-remaining.txt" || printf 'unknown\n' > "$evidence/networks-remaining.txt"
exit 0
