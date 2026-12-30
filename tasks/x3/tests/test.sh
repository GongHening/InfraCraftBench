#!/bin/bash
set -euo pipefail

repo= out= submission=
while (($#)); do
    case "$1" in
        --repo) repo=$(realpath "$2"); shift 2 ;;
        --out) out=$(realpath -m "$2"); shift 2 ;;
        --submission) submission=$(realpath "$2"); shift 2 ;;
        *) printf 'Unexpected argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
test -n "$repo" && test -n "$out"
# The adapter, the native grader (grading/) and the trusted driver (driver/) are found next to this program.
tests=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
unfit() {
    printf 'X3 cannot be graded here: %s\n' "$1" >&2
    exit 3
}
[[ -d ${CB_X3_ASSETS-} ]] || unfit 'CB_X3_ASSETS does not name the directory of the X3 assets'
assets=$(realpath "$CB_X3_ASSETS")
export CB_SINGLE_HOST_RUN="${CB_SINGLE_HOST_RUN:-cbx3-$(date -u +%s)-$$}"
export CB_DOCKER="${CB_DOCKER:-docker}"
if (( EUID != 0 )); then
    sudo -n true || unfit 'root or passwordless sudo is needed'
    exec sudo -n env CB_X3_ASSETS="$assets" CB_DOCKER="$CB_DOCKER" CB_SINGLE_HOST_RUN="$CB_SINGLE_HOST_RUN" \
        CB_X3_LEGACY_PROC_EVENTS="${CB_X3_LEGACY_PROC_EVENTS:-0}" \
        "$tests/test.sh" --repo "$repo" --out "$out" ${submission:+--submission "$submission"}
fi

umask 022
mkdir -p "$out"
if [[ -n "$(find "$out" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    printf 'X3 output directory must be empty\n' >&2
    exit 2
fi
if [[ -n ${SUDO_UID-} ]]; then
    trap 'chown -hR -- "$SUDO_UID:${SUDO_GID:?}" "$out"' EXIT
fi
source "$tests/setup.sh" "$out" "$assets"
# Nothing of the submission is read before this check and prepare.py have passed.
python3 -B "$tests/preflight.py" "$out" > "$out/preflight.log" 2>&1 || unfit "$(tail -n 1 "$out/preflight.log")"
prepare_args=("$assets" "$out")
if [[ -n "$submission" ]]; then
    prepare_args+=("$submission")
fi
python3 -B "$tests/prepare.py" "${prepare_args[@]}" > "$out/grade.log" 2>&1 || unfit "$(tail -n 1 "$out/grade.log")"
submission="${submission:-$out/reference}"
native_exit=0
# At the time limit the supervisor signals the process group. The grader then writes the verdicts it has,
# and this shell stays to normalize them.
trap : TERM
python3 -B "$tests/grading/grader.py" --submission "$submission" --out "$out/native" \
    --driver "$tests/driver/collect_cases.py" --runtime-lock "$out/runtime-lock.json" \
    --dataset "$assets/dataset" --python "$tests/driver/replay_python.py" \
    >> "$out/grade.log" 2>&1 || native_exit=$?
printf '%s\n' "$native_exit" > "$out/native.exit"
python3 -B "$tests/normalize.py" "$tests/profile.json" "$out"
