#!/usr/bin/env bash
set -euo pipefail

repo=
out=
submission=
while (($#)); do
    case "$1" in
        --repo) repo=$2; shift 2 ;;
        --out) out=$2; shift 2 ;;
        --submission) submission=$2; shift 2 ;;
        *) printf 'S9 unknown argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
[[ -n "$repo" && -n "$out" ]] || exit 2
repo=$(realpath "$repo")
mkdir -p "$out"
out=$(realpath "$out")
# The adapter and the grading sources are next to this program, the starting tree and the solution one
# level up. Only what several tasks share is taken from the checkout named by --repo.
driver=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
task=$(dirname "$driver")
grader="$driver/grading"
export CB_DOCKER=${CB_DOCKER:-sudo -n docker}
export CB_SINGLE_HOST_RUN=${CB_SINGLE_HOST_RUN:-s9-$(date +%s)-$$}
read -r -a dockerd <<< "$CB_DOCKER"
image=${CB_S9_IMAGE:-infracraftbench-build:dev}
label="org.infracraftbench.run=$CB_SINGLE_HOST_RUN"
uid="$(id -u):$(id -g)"
built="$out/build-source"
if [[ -z "$submission" ]]; then
    mode=reference
    reference="$out/reference-source"
    staging=(--source "$reference")
else
    mode=submission
    staging=(--source "$(realpath "$submission")")
fi
sandbox=(--cap-drop ALL --security-opt no-new-privileges)

unfit() {
    printf 'S9 cannot be graded here: %s\n' "$1" >&2
    exit 3
}
# Release bytes, fault targets and kill times follow from one secret. The supervisor gives both halves of a
# pair the same one, so that the submission and the reference meet the same run.
pair_seed=${ICB_PAIR_SEED-}
if [[ -v ICB_PAIR_SEED || -v ICB_PAIR_SIDE ]]; then
    [[ $pair_seed =~ ^[0-9a-f]{64}$ ]] || unfit "missing or invalid ICB_PAIR_SEED"
else
    pair_seed=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
fi
unset ICB_PAIR_SEED ICB_PAIR_SIDE ICB_PAIR_DIR
printf 'S9 isolated reference driver\n' > "$out/driver.log"
"${dockerd[@]}" image inspect "$image" > "$out/image.json" || unfit "image $image is missing"
python3 -B "$driver/preflight.py" --grader "$grader" --out "$out" || exit 3
for attempt in 1 2 3; do
    ! "$driver/build-idfs" "$repo" "$out/tools" >> "$out/virtual-disk-build.log" 2>&1 || break
    [[ "$attempt" -lt 3 ]] || { tail -n 5 "$out/virtual-disk-build.log" >&2; unfit "the virtual disk tool could not be built"; }
    sleep 5
done
if [[ -z "$submission" ]]; then
    { mkdir "$reference" && cp -a "$task/environment/app/." "$reference/" && "$task/solution/solve.sh" "$reference"; } \
        || unfit "the reference tree could not be assembled"
fi

# From here on the run always ends with a result.
fail_result() {
    local rc=$?
    if [[ ! -s "$out/result.json" ]]; then
        python3 - "$driver/profile.json" "$out/result.json" "$rc" <<'PY'
import json
import sys
from pathlib import Path
profile = json.loads(Path(sys.argv[1]).read_text())
profile.update(performance_metrics={}, status="INCONCLUSIVE", complete=False, score_valid=False, success=None, evidence=["driver.log"])
for row in profile["checks"]:
    row.update(status="INCONCLUSIVE", detail=f"Driver terminated before evidence reduction, exit {sys.argv[3]}")
Path(sys.argv[2]).write_text(json.dumps(profile, indent=2) + "\n")
PY
        trap - EXIT
        exit 2
    fi
}
trap fail_result EXIT
build_rc=0
sha=$(python3 -B "$driver/stage.py" --grader "$grader" --target "$built" "${staging[@]}" 2> "$out/build.log") || {
    # An unusable source tree is a failed build.
    build_rc=2
    sha=$(printf '' | sha256sum | cut -d ' ' -f 1)
}
if [[ -z "$submission" ]]; then
    [[ "$build_rc" -eq 0 ]] || { trap - EXIT; tail -n 1 "$out/build.log" >&2; unfit "could not stage the bundled reference"; }
    # stage.py has copied the assembled tree to $built, which is the copy that is built and graded.
    rm -rf "$reference"
fi
printf 'Submission source SHA-256 %s\n' "$sha" >> "$out/driver.log"
printf '%s\n' "$sha" > "$out/submission.sha256"

build() {
    "${dockerd[@]}" run --rm --network none --label "$label" --label org.infracraftbench.role=build \
        "${sandbox[@]}" --pids-limit 256 --user "$uid" --tmpfs /tmp:rw,size=2g \
        --env HOME=/tmp --env TMPDIR=/tmp --env GOCACHE=/tmp/go-cache --env GOPATH=/tmp/go \
        --env GOPROXY=off --env GOSUMDB=off --env GOTOOLCHAIN=local --env CARGO_NET_OFFLINE=true \
        --mount "type=bind,src=$built,dst=/submission" --workdir /submission \
        "$image" bash build.sh >> "$out/build.log" 2>&1
}
if [[ "$build_rc" -eq 0 ]]; then
    build || build_rc=$?
    if [[ "$build_rc" -eq 125 ]]; then
        # Docker did not start the container, so build.sh has not run yet.
        build_rc=0
        build || build_rc=$?
    fi
fi
for name in bin/brambled bin/bramble-origin bin/bramble-controller; do
    if [[ "$build_rc" -eq 0 && ! -x "$built/$name" ]]; then
        printf 'Missing executable %s\n' "$name" >> "$out/build.log"
        build_rc=1
    fi
done
if [[ "$build_rc" -eq 0 && ( ! -f "$built/lib/libbramble_native.so" || ! -f "$built/loader/bramble_loader/__init__.py" ) ]]; then
    printf 'Missing native library or loader artifact\n' >> "$out/build.log"
    build_rc=1
fi
if [[ "$build_rc" -eq 0 ]]; then
    chmod -R u=rwX,go=rX "$built" || printf 'chmod returned %d\n' "$?" >> "$out/driver.log"
    mkdir "$out/local-native"
    CB_S9_PAIR_SEED=$pair_seed python3 -B "$driver/local_run.py" "$repo" "$built" "$out/local-native" "$image" "$label" \
        > "$out/local.log" 2>&1 || printf 'Local evaluator returned %d\n' "$?" >> "$out/driver.log"
    CB_S9_PAIR_SEED=$pair_seed TMPDIR="$out" python3 -B "$driver/trials.py" --out "$out/topology" --built "$built" \
        --grader "$grader" --sha256 "$sha" --idfs "$out/tools/idfs" \
        > "$out/topology.log" 2>&1 || printf 'Topology evaluator returned %d\n' "$?" >> "$out/driver.log"
fi

finish=(--sha256 "$sha" --build-exit "$build_rc" --mode "$mode")
rc=0
"${dockerd[@]}" run --rm --network none --label "$label" --label org.infracraftbench.role=reducer \
    "${sandbox[@]}" --pids-limit 256 --user "$uid" --cap-add DAC_OVERRIDE \
    --mount "type=bind,src=$out,dst=/out" \
    --mount "type=bind,src=$grader,dst=/grading,readonly" \
    --mount "type=bind,src=$driver,dst=/evaluator,readonly" "$image" \
    python3 -B /evaluator/finish.py --out /out --grader /grading --profile /evaluator/profile.json "${finish[@]}" || rc=$?
if [[ ! -s "$out/result.json" ]]; then
    # The container did not come up. The reduction runs no submission code and can do without it.
    rc=0
    python3 -B "$driver/finish.py" --out "$out" --grader "$grader" --profile "$driver/profile.json" "${finish[@]}" || rc=$?
fi
exit "$rc"
