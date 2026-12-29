#!/usr/bin/env bash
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
: "${repo:?--repo required}" "${out:?--out required}"
# Exit 3 before the submission is touched: this host cannot grade S2, and no result is written.
refuse() { printf 'S2 cannot be graded here: %s\n' "$1"; exit 3; }
# sudo normally clears the environment. Pass this only to execute's stdin,
# never in command arguments, the execution log or a participant container.
pair_seed=${ICB_PAIR_SEED-}
if [[ -v ICB_PAIR_SIDE || -v ICB_PAIR_SEED ]]; then
    [[ $pair_seed =~ ^[0-9a-f]{64}$ ]] || refuse "missing or invalid ICB_PAIR_SEED"
fi
unset ICB_PAIR_SEED ICB_PAIR_SIDE ICB_PAIR_DIR
here=$(dirname "$(realpath "$0")")
task_dir=$(dirname "$here")
mkdir -p "$out"
test ! -e "$out/execution.log"
as_root=()
read -r -a engine <<< "${CB_DOCKER:-docker}"
if [[ ${engine[0]##*/} == sudo && ${engine[1]:-} == -n ]]; then engine=("${engine[@]:2}"); fi
docker_host=${DOCKER_HOST:-unix:///var/run/docker.sock}
if ((${#engine[@]} == 3)) && [[ ${engine[1]} == --host ]]; then
    docker_host=${engine[2]}
elif ((${#engine[@]} != 1)); then
    refuse "CB_DOCKER is not a Docker executable with an optional local --host"
fi
if [[ $docker_host != unix:///* ]]; then
    refuse "Docker must use a local Unix socket"
fi
docker_bin=$(command -v "${engine[0]}") || refuse "${engine[0]} not found"
if ((EUID != 0)); then as_root=(sudo -n); fi
"${as_root[@]}" true || refuse "root privileges are required"
assets=$(realpath -e "${CB_S2_ASSETS:-/nonexistent}") || refuse "CB_S2_ASSETS does not name the pinned S2 assets directory"
scratch=${CB_S2_SCRATCH:-/dev/shm}
[[ -d "$scratch" ]] || refuse "no scratch directory $scratch"
run_id=${CB_SINGLE_HOST_RUN:-"s2-$(date +%s)-$$"}
uidgid="$(id -u):$(id -g)"
rc=0
mode=submission
{
    if [[ -z "$submission" ]]; then
        mode=reference
        # The bundled reference is the starting tree with the solution applied.
        submission="$out/reference"
        mkdir "$submission"
        cp -a "$task_dir/environment/app/." "$submission/"
        "$task_dir/solution/solve.sh" "$submission"
    fi
    printf '%s\n' "$pair_seed" | "${as_root[@]}" env DOCKER_HOST="$docker_host" CB_NATIVE_DOCKER="$docker_bin" CB_SINGLE_HOST_RUN="$run_id" CB_S2_UID_GID="$uidgid" \
        "$here/execute" "$out" "$submission" "$assets" "$scratch" "$repo" --pair-stdin || rc=$?
} > "$out/execution.log" 2>&1
"${as_root[@]}" chown -R --no-dereference "$uidgid" "$out" || printf 'Some files under %s keep their owner\n' "$out"
if ((rc == 3)); then
    refuse "$(tail -n 1 "$out/execution.log")"
fi
exec python3 -B "$here/normalize.py" "$here/profile.json" "$out" "$mode"
