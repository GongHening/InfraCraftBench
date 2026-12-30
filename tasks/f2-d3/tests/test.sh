#!/usr/bin/env bash
# Grade a submission of F2-D3, or without --submission the bundled reference.
#   test.sh --repo CHECKOUT --out NEW_DIR [--submission DIR] [--bootstrap]
# CB_F2_KIT names the unpacked grading kit. Without --submission, CB_F2_VENDOR names the vendor tree of
# Go modules that the bundled reference is built with. Everything this program writes is below NEW_DIR.
# Exit status: 0 every scored check passed, 1 a check failed, 2 no check failed and some were not observed,
# each with NEW_DIR/result.json; 3 this host or its grading assets cannot grade the task. Then the submission
# was not touched, there is no result.json, and the last line of the output says what is missing.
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
if [[ -z $repo || -z $out ]]; then
    printf 'Usage: test.sh --repo CHECKOUT --out NEW_DIR [--submission DIR] [--bootstrap]\n' >&2
    exit 2
fi
if [[ -n $(find "$out" -mindepth 1 -maxdepth 1 -print -quit) ]]; then
    printf 'output directory must be empty: %s\n' "$out" >&2
    exit 2
fi
read -r -a engine <<< "${CB_DOCKER:-docker}"
run_id=${CB_SINGLE_HOST_RUN:-f2-d3-$(date +%s)-$$}
net=$(printf '%s' "$run_id" | sha256sum | cut -c1-16)
net="f2d3-$net"
eval_name="$net-evaluator"
label="org.infracraftbench.run=$run_id"
tools="$out/evaluator-tools"
cleanup() {
    "${engine[@]}" ps -aq --filter "label=$label" | xargs -r "${engine[@]}" rm -f
    "${engine[@]}" network rm "$net"
    rm -rf -- "$tools"
} >> "$out/cleanup.log" 2>&1
# Until the evaluator container has started, a command that fails means that this host cannot grade.
step=
unfit() { step=$1; exit 3; }
finish() {
    ((prepared)) || printf 'F2-D3 cannot be graded here: %s\n' "$step" >&2
    trap - EXIT
    set +e
    cleanup
    ((prepared)) || exit 3
}
prepared=0
trap finish EXIT
trap 'prepared=1; exit 2' INT TERM
if [[ ! -d ${CB_F2_KIT:-} ]]; then
    unfit "CB_F2_KIT=${CB_F2_KIT:-} is not an unpacked grading kit"
fi
# The reference's deploy.sh builds with `go build -mod=vendor`, and the builder has no network. The vendor
# tree is not in the repository: it is the asset image f2-vendor-30596c1c of task.toml, which the
# launcher unpacks. A submission is built as it is; nothing is added to it.
vendor=
if [[ -z $submission ]]; then
    if [[ ! -f ${CB_F2_VENDOR:-}/modules.txt ]]; then
        unfit "the bundled reference needs its Go modules: CB_F2_VENDOR=${CB_F2_VENDOR:-} has no modules.txt"
    fi
    vendor=$(realpath "$CB_F2_VENDOR")
fi
kit=$(realpath "$CB_F2_KIT")
socket=${DOCKER_HOST:-unix:///var/run/docker.sock}
if [[ $socket != unix://* ]]; then
    unfit 'a local Docker socket is needed'
fi
socket=${socket#unix://}
# The evaluator container drives the engine with a Docker CLI handed to it from here. The engine resolves
# a bind-mount source on its own host, and this script may run in a grader container whose /usr/bin is not
# that host's. A copy in the output directory is a path both sides see; it is removed with the containers.
step='the Docker client cannot be copied'
mkdir -m 0755 "$tools"
install -m 0755 "$(command -v docker)" "$tools/docker"
step='the workload traces differ from tests/trace-pins.json (kit-validation.log)'
python3 - "$adapter/trace-pins.json" "$kit/runtime/traces" >> "$out/kit-validation.log" <<'PYTHON'
import hashlib
import json
from pathlib import Path
import sys

pins, traces = map(Path, sys.argv[1:])
manifest = json.loads((traces / "manifest.json").read_text())
for pin in json.loads(pins.read_text()):
    filename = pin["file"]
    payload = (traces / filename).read_bytes()
    if (len(payload) != pin["bytes"] or hashlib.sha256(payload).hexdigest() != pin["sha256"]
            or manifest["files"][filename] != pin["sha256"]):
        raise SystemExit(f"trusted workload trace mismatch: {filename}")
    print(f"{filename}: source pin verified")
PYTHON
step='the node image or the build image is missing'
"${engine[@]}" image inspect --format '{{.Id}} {{json .RepoTags}}' \
    "${CB_NODE_IMAGE:-infracraftbench-node:dev}" "${CB_BUILD_IMAGE:-infracraftbench-build:dev}" > "$out/images.txt"
# The task owns the complete native evaluator and the device customization.
step='the grading sources cannot be staged'
mkdir -p "$out/source/infrastructure" "$out/source/tasks/f2-d3/tests"
cp -a "$repo/infrastructure/"{cbtools,simaccel} "$out/source/infrastructure/"
cp -a "$adapter/runtime/simaccel/." "$out/source/infrastructure/simaccel/"
cp -a "$adapter/"{evaluate.py,acquisition.py,scenarios.py,cases.py,metrics.py,faults.py,native_grader,profile.json,performance.json} "$out/source/tasks/f2-d3/tests/"
mkdir -p "$out/source/infrastructure/simaccel/oracle/build"
cp "$kit"/oracle/lib*.so "$out/source/infrastructure/simaccel/oracle/build/"
# The package the evaluator checks: the grading files of the task, and the statement and the documents
# the agent is given, copied as they are.
mkdir "$out/package"
cp -a "$task/tests/package/." "$out/package/"
cp -a "$task/environment/task" "$out/package/task"
cp -a "$task/instruction.md" "$out/package/instruction.md"
# Without a submission the bundled reference is graded. The evaluator takes it from the package's
# solution directory, as it always did: the task's solution, with the vendor tree as its vendor/.
if [[ -z $submission ]]; then
    mkdir "$out/package/solution"
    "$task/solution/solve.sh" "$out/package/solution"
    mkdir "$out/package/solution/vendor"
    cp -a "$vendor/." "$out/package/solution/vendor/"
fi
# File modes are set to those the package was verified with (0644 or 0755, directories 0755), whatever
# umask the checkout was made with.
chmod -R u=rwX,go=rX "$out/package"
step='a Docker network cannot be created'
"${engine[@]}" network create --internal --label "$label" "$net" > "$out/network.id"
node_image=${CB_NODE_IMAGE:-infracraftbench-node:dev}
args=(--init --network "$net" --label "$label" --read-only --memory 4g --pids-limit 1024
    --tmpfs /tmp:size=256m,mode=1777 -v "$out:$out" -v "$out:/grader-trial" -v "$kit:$kit:ro"
    -v "$tools/docker:/usr/bin/docker:ro" -v "$socket:/var/run/docker.sock"
    -e "CB_F2_KIT=$kit" -e "CB_F2_TRIAL=$out" -e "CB_F2_RUNTIME=$kit/runtime"
    -e "CB_NODE_IMAGE=$node_image" -e "CB_BUILD_IMAGE=${CB_BUILD_IMAGE:-infracraftbench-build:dev}"
    -e "CB_REPO_ROOT=$out/source" -e "CB_SINGLE_HOST_RUN=$run_id" -e "CB_F2_NETWORK=$net"
    -e "CB_GRADE_TIMEOUT_S=${CB_GRADE_TIMEOUT_S:-43200}"
    -e "PYTHONPATH=$out/source/infrastructure:$kit/python:$kit/runtime/shared/python:$kit/oracle:$out/source/infrastructure/simaccel/oracle"
    -e PYTHONDONTWRITEBYTECODE=1)
evaluate=(python3 "$out/source/tasks/f2-d3/tests/evaluate.py")
# The container of the host checks has the mounts and the environment of the evaluator, and not the submission.
step='the host checks failed (host-checks.log)'
if ! "${engine[@]}" run --rm --name "$net-preflight" --label org.infracraftbench.role=preflight "${args[@]}" \
        "$node_image" "${evaluate[@]}" --preflight > "$out/host-checks.log" 2>&1; then
    tail -n 20 "$out/host-checks.log" >&2
    reason=$(sed -n 's/^F2-D3 cannot be graded here: //p' "$out/host-checks.log" | tail -n 1)
    unfit "${reason:-$step}"
fi
if [[ -n $submission ]]; then
    args+=(-v "$submission:/submission:ro")
    evaluate+=(--submission /submission)
fi
# The supervisor's private /tmp directory is visible to the local Docker
# engine. Only the evaluator sees the clock cache. Pass the seed by name to
# docker exec, never as an argument or as a deployment container setting.
pair=()
exec_engine=("${engine[@]}")
if [[ -v ICB_PAIR_SEED || -v ICB_PAIR_SIDE || -v ICB_PAIR_DIR ]]; then
    step='the supervisor pairing environment is incomplete'
    [[ $ICB_PAIR_SEED =~ ^[0-9a-f]{64}$ && $ICB_PAIR_SIDE =~ ^(submission|reference)$ ]]
    [[ $ICB_PAIR_DIR == /* && -d $ICB_PAIR_DIR ]]
    args+=(--mount "type=bind,source=$ICB_PAIR_DIR,target=/icb-pair")
    if [[ ${engine[0]##*/} == sudo ]]; then
        exec_engine=("${engine[0]}" --preserve-env=ICB_PAIR_SEED,ICB_PAIR_SIDE "${engine[@]:1}")
    fi
    pair=(-e ICB_PAIR_SEED -e ICB_PAIR_SIDE -e ICB_PAIR_CASE=F2-D3-SETUP:0 -e ICB_PAIR_DIR=/icb-pair)
fi
step='the evaluator container does not start'
evaluator="$("${engine[@]}" run -d --name "$eval_name" --label org.infracraftbench.role=evaluator "${args[@]}" \
    "$node_image" sleep infinity)"
prepared=1
printf '{"name":"%s","role":"evaluator","id":"%s"}\n' "$eval_name" "$evaluator" > "$out/containers.jsonl"
# From here on every outcome is a result: a problem costs the checks that it touches.
set +e
"${exec_engine[@]}" exec "${pair[@]}" -e "CB_F2_BOOTSTRAP_CHECKS=${CB_F2_BOOTSTRAP_CHECKS:-}" \
    -e "CB_F2_BOOTSTRAP_NATIVE_SEEDS=${CB_F2_BOOTSTRAP_NATIVE_SEEDS:-0}" "$eval_name" \
    "${evaluate[@]}" ${bootstrap:+"$bootstrap"} > "$out/driver.log" 2>&1
rc=$?
if [[ -n $bootstrap ]]; then exit "$rc"; fi
if [[ ! -s $out/result.json ]]; then
    # The grading process was killed. The checks that it recorded count.
    "${engine[@]}" start "$eval_name" >> "$out/driver.log" 2>&1
    "${engine[@]}" exec "$eval_name" "${evaluate[@]}" --report >> "$out/driver.log" 2>&1
fi
trap - EXIT
cleanup
clean=true
if [[ -n $("${engine[@]}" ps -aq --filter "label=$label") ||
        -n $("${engine[@]}" network ls -q --filter "label=$label") ]]; then
    clean=false
fi
python3 - "$adapter/profile.json" "$out/result.json" "$clean" <<'PYTHON'
import json
from pathlib import Path
import sys
import tempfile

profile, terminal = map(Path, sys.argv[1:3])
if terminal.is_file():
    doc = json.loads(terminal.read_text())
else:
    doc = json.loads(profile.read_text())
    doc.update(status="INCONCLUSIVE", complete=False, score_valid=False, success=None,
               performance_metrics={}, performance_workloads={},
               evidence=["driver.log", "containers.jsonl"])
    for row in doc["checks"]:
        row.update(status="INCONCLUSIVE", detail="the evaluator container wrote no result")
doc["cleanup_verified"] = sys.argv[3] == "true"
doc["evidence"].extend(["cleanup.log", "network.id", "kit-validation.log", "images.txt"])
with tempfile.NamedTemporaryFile(mode="w", dir=terminal.parent, delete=False) as pending:
    json.dump(doc, pending, indent=2)
    pending.write("\n")
    staged = Path(pending.name)
staged.replace(terminal)
raise SystemExit({"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[doc["status"]])
PYTHON
