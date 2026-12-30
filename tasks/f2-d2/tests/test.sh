#!/usr/bin/env bash
# Grade a submission of F2-D2, or without --submission the bundled reference.
#   test.sh --repo CHECKOUT --out NEW_DIR [--submission DIR] [--bootstrap]
# CB_F2_KIT names the unpacked grading kit. Without --submission, CB_F2_VENDOR names the vendor tree of
# Go modules that the bundled reference is built with. Everything this program writes is below NEW_DIR.
# Exit codes: 0 every mandatory check passed, 1 one of them failed, 2 one of them was not observed (all three
# with result.json); 3 without result.json: this host cannot grade the task, and the submission was not touched.
set -euo pipefail

adapter=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
task=$(dirname "$adapter")
repo= out= submission= bootstrap=
while (($#)); do
    case "$1" in
        --repo) repo=$(realpath "$2"); shift 2 ;;
        --out) mkdir -p "$2"; out=$(realpath "$2"); shift 2 ;;
        --submission) submission=$(realpath "$2"); shift 2 ;;
        --bootstrap) bootstrap=--bootstrap; shift ;;
        *) printf 'unknown argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
: "${repo:?--repo required}" "${out:?--out required}"
# Until the evaluator container runs, `need` says what the next step requires of the host; finish() reports it.
grading= need= engine=() net= label= tools=
cleanup() {
    [[ -n $net ]] || return 0
    local ids networks
    ids=$("${engine[@]}" ps -aq --filter "label=$label")
    if [[ -n $ids ]]; then
        xargs -r "${engine[@]}" rm -f <<< "$ids" >> "$out/cleanup.log" 2>&1
    fi
    "${engine[@]}" network rm "$net" >> "$out/cleanup.log" 2>&1
    rm -rf -- "$tools"
    ids=$("${engine[@]}" ps -aq --filter "label=$label")
    networks=$("${engine[@]}" network ls -q --filter "label=$label")
    printf 'remaining containers: %s\nremaining networks: %s\n' "$ids" "$networks" >> "$out/cleanup.log"
}
finish() {
    local rc=$?
    trap - EXIT
    set +e
    cleanup
    if [[ -z $grading ]]; then
        printf 'F2-D2 cannot be graded on this host; required: %s\n' "$need" >&2
        exit 3
    fi
    if [[ -n $bootstrap ]]; then exit "$rc"; fi
    PYTHONPATH="$out/source/infrastructure" python3 -B "$adapter/result.py" "$out"
    exit $?   # a bare exit would return the status from before the trap
}
trap finish EXIT
trap 'exit 2' INT TERM
need='CB_F2_KIT, the directory of the unpacked grading kit'
[[ -d ${CB_F2_KIT:-} ]]
# The reference's deploy.sh builds with `go build -mod=vendor`, and the builder has no network. The vendor
# tree is not in the repository: it is the asset image f2-vendor-30596c1c of task.toml, which the
# launcher unpacks. A submission is built as it is; nothing is added to it.
vendor=
if [[ -z $submission ]]; then
    need='CB_F2_VENDOR, the vendor tree (with modules.txt) of the Go modules of the bundled reference'
    [[ -f ${CB_F2_VENDOR:-}/modules.txt ]]
    vendor=$(realpath "$CB_F2_VENDOR")
fi
need='an output directory whose path has at most 65 bytes'
(($(printf '%s' "$out" | wc -c) <= 65))
kit=$(realpath "$CB_F2_KIT")
need='a Docker CLI on PATH'
read -r -a engine <<< "${CB_DOCKER:-docker}"
# The evaluator container drives the engine with a Docker CLI handed to it from here. The engine resolves
# a bind-mount source on its own host, and this script may run in a grader container whose /usr/bin is not
# that host's. A copy in the output directory is a path both sides see; it is removed with the containers.
tools="$out/evaluator-tools"
mkdir -m 0755 "$tools"
install -m 0755 "$(command -v docker)" "$tools/docker"
docker_bin="$tools/docker"
socket=/var/run/docker.sock
for ((i=0;i<${#engine[@]};i++)); do
    if [[ ${engine[i]} == --host && ${engine[i+1]:-} == unix://* ]]; then
        socket=${engine[i+1]#unix://}
    fi
done
run_id=${CB_SINGLE_HOST_RUN:-f2-d2-$(date +%s)-$$}
label="org.infracraftbench.run=$run_id"
net="f2d2-$(printf '%s' "$run_id" | sha256sum | cut -c1-16)"
eval_name="$net-evaluator"
node_image=${CB_NODE_IMAGE:-infracraftbench-node:dev}
build_image=${CB_BUILD_IMAGE:-infracraftbench-build:dev}
need="a Docker engine with the images $node_image and $build_image"
"${engine[@]}" image inspect --format '{{json .Id}}' "$node_image" "$build_image" > "$out/images.jsonl"
need='grading sources and a trace manifest matching the kit'
# Keep the adapter, native checks and profile together in the evaluator.
mkdir -p "$out/source/infrastructure" "$out/source/tasks/f2-d2/tests"
cp -a "$repo/infrastructure/"{cbtools,simaccel} "$out/source/infrastructure/"
cp -a "$adapter/"{evaluate.py,native_coverage.py,native_grader,profile.json} "$out/source/tasks/f2-d2/tests/"
cp "$adapter/trace-pins.json" "$out/trace-pins.json"
cmp "$out/trace-pins.json" "$kit/runtime/traces/manifest.json"
# The package the evaluator checks: the grading files of the task, and the statement and the documents
# the agent is given, copied as they are. File modes are set to those the package was verified with
# (0644, directories 0755), whatever umask the checkout was made with.
need='a complete grading package and source tree'
mkdir "$out/package"
cp -a "$task/tests/package/." "$out/package/"
cp -a "$task/environment/task" "$out/package/task"
cp -a "$task/instruction.md" "$out/package/instruction.md"
chmod -R u=rwX,go=rX "$out/package"
# Without a submission the bundled reference is graded: the task's solution put into a new directory,
# with the vendor tree as its vendor/ directory.
if [[ -z $submission ]]; then
    mkdir "$out/reference"
    "$task/solution/solve.sh" "$out/reference"
    mkdir "$out/reference/vendor"
    cp -a "$vendor/." "$out/reference/vendor/"
fi
need='a Docker engine that can create an internal network'
"${engine[@]}" network create --internal --label "$label" "$net" > "$out/network.id"
common=(--init --network "$net" --label "$label" --read-only --memory 10g --pids-limit 1024
    --tmpfs /tmp:size=256m,mode=1777 -v "$out:$out" -v "$kit:$kit:ro"
    -v "$docker_bin:/usr/bin/docker:ro" -v "$socket:/var/run/docker.sock"
    -e "CB_F2_KIT=$kit" -e "CB_F2_TRIAL=$out" -e "CB_F2_RUNTIME=$kit/runtime"
    -e "CB_REPO_ROOT=$out/source" -e "CB_SINGLE_HOST_RUN=$run_id" -e "CB_F2_NETWORK=$net"
    -e "CB_NODE_IMAGE=$node_image" -e "CB_BUILD_IMAGE=$build_image"
    -e "PYTHONPATH=$out/source/infrastructure:$kit/python:$kit/runtime/shared/python:$kit/oracle:$out/source/infrastructure/simaccel/oracle"
    -e PYTHONDONTWRITEBYTECODE=1)
mkdir -p "$out/source/infrastructure/simaccel/oracle/build"
cp "$kit"/oracle/lib*.so "$out/source/infrastructure/simaccel/oracle/build/"
evaluate=(python3 "$out/source/tasks/f2-d2/tests/evaluate.py")
need='the conditions of task.toml [verifier.host] (the last lines of preflight.log name the one that is missing)'
if ! "${engine[@]}" run --rm --name "$net-preflight" --label org.infracraftbench.role=preflight "${common[@]}" \
    "$node_image" "${evaluate[@]}" --preflight > "$out/preflight.log" 2>&1; then
    tail -n 5 "$out/preflight.log" >&2
    need=$(tail -n 1 "$out/preflight.log")
    exit 3
fi
# Only the evaluator process receives the private seed, by environment name.
# It never appears in a command argument or in the deployment containers.
pair=()
exec_engine=("${engine[@]}")
if [[ -v ICB_PAIR_SEED || -v ICB_PAIR_SIDE || -v ICB_PAIR_DIR ]]; then
    need='a complete supervisor pairing environment'
    [[ $ICB_PAIR_SEED =~ ^[0-9a-f]{64}$ && $ICB_PAIR_SIDE =~ ^(submission|reference)$ ]]
    if [[ ${engine[0]##*/} == sudo ]]; then
        exec_engine=("${engine[0]}" --preserve-env=ICB_PAIR_SEED,ICB_PAIR_SIDE "${engine[@]:1}")
    fi
    pair=(-e ICB_PAIR_SEED -e ICB_PAIR_SIDE -e ICB_PAIR_CASE=F2-D2-SETUP:0)
fi
options=()
if [[ -n $submission ]]; then
    common+=(-v "$submission:/submission:ro")
    options+=(--submission /submission)
fi
if [[ -n $bootstrap ]]; then options+=("$bootstrap"); fi
need='a Docker engine that starts the evaluator container'
evaluator="$("${engine[@]}" run -d --name "$eval_name" --label org.infracraftbench.role=evaluator "${common[@]}" \
    "$node_image" sleep infinity)"
grading=1
printf '{"name":"%s","role":"evaluator","id":"%s"}\n' "$eval_name" "$evaluator" > "$out/containers.jsonl"
"${exec_engine[@]}" exec "${pair[@]}" "$eval_name" "${evaluate[@]}" "${options[@]}" > "$out/driver.log" 2>&1
