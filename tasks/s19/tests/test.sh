#!/usr/bin/env bash
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"

# The evaluator validates its capture against a Draft 2020-12 schema (jsonschema 4 or newer).
# S19_EVAL_PYTHON or CB_PYTHON selects the interpreter. Without either, python3 is used when it has
# such a jsonschema; otherwise the CPython of the runtime image and the jsonschema 4.26.0 of
# its environment are copied out of the image next to the output directory and removed when the run
# ends, so the profile does not depend on the Python packages of the machine that runs it.
python="${S19_EVAL_PYTHON:-${CB_PYTHON:-}}"
if [[ -n $python ]]; then
    exec "$python" -B "$root/single_host.py" "$@"
fi
if python3 -c 'from jsonschema import Draft202012Validator' 2>/dev/null; then
    exec python3 -B "$root/single_host.py" "$@"
fi

out= previous=
for argument in "$@"; do
    if [[ $previous == --out ]]; then out=$argument; fi
    if [[ $argument == --out=* ]]; then out=${argument#--out=}; fi
    previous=$argument
done
[[ -n $out ]] || { echo "S19: --out is required" >&2; exit 3; }
image=infracraftbench-s19-runtime:dev
read -r -a engine <<< "${CB_DOCKER:-sudo -n docker}"

mkdir -p -- "$(dirname -- "$(realpath -m -- "$out")")"
scratch=$(mktemp -d "$(dirname -- "$(realpath -m -- "$out")")/.s19-evaluator-python.XXXXXXXX")
container=
cleanup() {
    [[ -z $container ]] || "${engine[@]}" rm -f "$container" >/dev/null 2>&1 || true
    rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

export_interpreter() {    # the image's CPython with the jsonschema of its environment, as $scratch/cpython
    local site=lib/python3.13/site-packages package
    # The container is only created: its file system is read with docker cp and it never runs.
    container=$("${engine[@]}" create --network none \
        --label "org.infracraftbench.run=${CB_SINGLE_HOST_RUN:-s19-manual-$$}" \
        --label org.infracraftbench.role=evaluator-python "$image" /bin/true) || return 1
    mkdir -p "$scratch/cpython/$site" || return 1
    "${engine[@]}" cp "$container:/opt/infracraftbench/cpython/." - \
        | tar --extract --file - --directory "$scratch/cpython" --no-same-owner || return 1
    for package in attr attrs jsonschema jsonschema_specifications referencing rpds typing_extensions.py; do
        "${engine[@]}" cp "$container:/opt/infracraftbench/torch-venv/$site/$package" - \
            | tar --extract --file - --directory "$scratch/cpython/$site" --no-same-owner || return 1
    done
    "${engine[@]}" rm -f "$container" >/dev/null || return 1
    container=
    "$scratch/cpython/bin/python3.13" -c 'from jsonschema import Draft202012Validator'
}
export_interpreter \
    || { echo "S19: cannot take an interpreter with a Draft 2020-12 jsonschema from $image" >&2; exit 3; }
python=$scratch/cpython/bin/python3.13

status=0
"$python" -B "$root/single_host.py" "$@" || status=$?
exit "$status"
