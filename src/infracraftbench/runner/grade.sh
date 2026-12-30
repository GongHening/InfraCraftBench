#!/usr/bin/env bash
# Grade any InfraCraftBench task with the common grader environment.
#
#   icb grade --task ID --out DIR [--submission DIR] [--image REF] [--full] [--mount DIR]...
#   icb grade --task ID --pull-only [--image REF] [--full]
#
# DIR must be new. Exit 0 is PASS and 1 is FAIL, each with DIR/result.json.
# Exit 2 means no valid grade. Without --submission the reference runs.
# --pull-only prepares the Docker cache. --full selects the full task matrix when available.
# Build the shared local image on first use. --image or CB_GRADER_IMAGE selects
# an alternate build. The grader always reads the current checkout.
#
# CB_DOCKER is the command for this host's Docker engine (for example 'sudo -n docker'); the grader reaches
# the same engine through /var/run/docker.sock. Every other CB_* variable of the environment is passed to
# the grader, except the model credentials, which grading does not use. A directory named by one of them
# or by --mount is mounted at its own path.
#
# The grader starts the task's containers through this host's engine and observes them from outside, so
# its own container is privileged, shares the host's PID, network, IPC and cgroup namespaces, and sees
# the host's /dev, /sys, /run, /tmp, /var/tmp, kernel headers and the parent of DIR at their own paths.
# To stop a run, interrupt this command or stop the container (docker stop cb-grader-<task>-<pid>): the
# grader removes the task's containers before it ends, which can take a few minutes.
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
die() { printf 'grade: %s\n' "$*" >&2; exit 2; }
trap 'exit 2' TERM INT HUP
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }

task= out= submission= image=${CB_GRADER_IMAGE:-} pull_only= full=
extra=()
while (($#)); do
    case "$1" in
        --task|--out|--submission|--image|--mount)
            (($# >= 2)) && [[ -n $2 ]] || die "$1 needs a value"
            case "$1" in
                --task) task=$2 ;;
                --out) out=$2 ;;
                --submission) submission=$2 ;;
                --image) image=$2 ;;
                --mount) extra+=("$2") ;;
            esac
            shift 2 ;;
        --pull-only) pull_only=1; shift ;;
        --full) full=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown argument $1" ;;
    esac
done
[[ -n $task ]] || die "--task is required"
task=${task^^}
[[ $task =~ ^[A-Z0-9][A-Z0-9_-]*$ ]] || die "$task is not a task ID"
root=$(cd "$here/../../.." && pwd -P) || die "cannot find the checkout above $here"
task_dir=$root/tasks/${task,,}
[[ -z $full || -f $task_dir/tests/grading/matrix_config.py ]] || die "$task has no full matrix"
toml=$task_dir/task.toml
[[ -f $toml ]] || die "$task is not a task of this checkout: $toml does not exist"
[[ -s $task_dir/tests/rubric.json ]] || die "missing or empty rubric: $task_dir/tests/rubric.json"
local_image=infracraftbench-grader:local
read -r -a engine <<< "${CB_DOCKER:-docker}"
"${engine[@]}" version --format '{{.Server.Version}}' >/dev/null \
    || die "the Docker engine does not answer (CB_DOCKER=${CB_DOCKER:-docker})"

# Directories the grading program writes to and hands to the task's containers are shared with the host in
# both directions (rshared): a volume it mounts there must be visible to the engine.
shared=(/tmp /var/tmp)
readonly_paths=()
for path in /lib/modules /usr/src; do
    [[ ! -d $path ]] || readonly_paths+=("$path")
done
docker_root=$("${engine[@]}" info --format '{{.DockerRootDir}}') || die "the Docker engine does not name its root directory"
[[ ! -d $docker_root ]] || readonly_paths+=("$docker_root")
# The receipt identifies the host by the digest of its machine ID.
[[ ! -f /etc/machine-id ]] || readonly_paths+=(/etc/machine-id)

arguments=(--task "$task")
if [[ -n $pull_only ]]; then
    arguments+=(--pull-only)
else
    [[ -n $out ]] || die "--out is required"
    out=$(realpath -m -- "$out") || die "--out is not a usable path"
    [[ ! -e $out ]] || die "--out must name a new directory"
    parent=$(dirname "$out")
    [[ $parent != / ]] || die "--out must not be directly below /"
    mkdir -p -- "$parent" || die "cannot create $parent"
    shared+=("$parent")
    arguments+=(--out "$out")
    if [[ -n $submission ]]; then
        submission=$(realpath -e -- "$submission") || die "--submission does not exist"
        readonly_paths+=("$submission")
        arguments+=(--submission "$submission")
    fi
fi
if [[ -n ${CB_ASSET_DIR:-} ]]; then
    [[ -d $CB_ASSET_DIR ]] || die "CB_ASSET_DIR needs an existing directory"
    CB_ASSET_DIR=$(realpath -e -- "$CB_ASSET_DIR") || die "cannot resolve CB_ASSET_DIR"
    [[ $CB_ASSET_DIR != / ]] || die "CB_ASSET_DIR must not be /"
    readonly_paths+=("$CB_ASSET_DIR")
fi
for path in "${extra[@]}"; do
    path=$(realpath -e -- "$path") && [[ -d $path && $path != / ]] || die "--mount needs an existing directory other than /"
    shared+=("$path")
done

# Resolve one local image for this invocation and the nested mount probe.
image=${image:-$local_image}
inspect_image() { "${engine[@]}" image inspect --format '{{.Id}}' "$image"; }
if ! image_id=$(inspect_image 2>/dev/null); then
    if [[ $image == "$local_image" ]]; then
        "$root/images/build.sh" grader || die "cannot build $image"
    else
        "${engine[@]}" pull "$image" || die "cannot pull $image"
    fi
    image_id=$(inspect_image) || die "cannot inspect $image"
fi
[[ -z $full ]] || arguments+=(--full)

environment=(-e "CB_UID=$(id -u)" -e "CB_GID=$(id -g)" -e "CB_GRADER_IMAGE=$image_id")
while IFS= read -r -d '' entry; do
    name=${entry%%=*} value=${entry#*=}
    case "$name" in
        # Set by this command or by the image.
        CB_DOCKER|CB_UID|CB_GID|CB_GRADER_IMAGE|CB_TASK) continue ;;
        # Model credentials and endpoints belong to an agent run; they would only be exposed here.
        CB_API_KEY|CB_BASE_URL|CB_MODEL|CB_SMALL_MODEL|CB_AUTH_HEADER|CB_CUSTOM_HEADERS) continue ;;
        CB_*) ;;
        *) continue ;;
    esac
    environment+=(-e "$name=$value")
    if [[ $name != CB_ASSET_DIR && $value == /* && $value != / && -d $value ]]; then
        # The grader and the task's containers use the directory under the name the variable gives.
        resolved=$(realpath -e -- "$value") || die "$name names a directory that cannot be resolved"
        [[ $resolved == "${value%/}" ]] \
            || die "$name names $value, which resolves to $resolved; give the resolved path"
        shared+=("$resolved")
    fi
done < <(env -0)

# A bind below an rshared bind would propagate to the host and stay mounted there after the run. So only
# the outermost of the shared directories are bound, and a read-only path inside one of them is not bound
# again: the shared directory already shows it.
inside() { [[ $1 == "$2" || $1 == "$2"/* ]]; }
mounts=()
outermost=()
for path in "${shared[@]}"; do
    keep=1
    for other in "${shared[@]}"; do
        if [[ $other != "$path" ]] && inside "$path" "$other"; then keep=; break; fi
    done
    for other in "${outermost[@]}"; do
        [[ $other != "$path" ]] || keep=
    done
    [[ -z $keep ]] || outermost+=("$path")
done
bind() {    # bind PATH [OPTION]: the host's PATH at the same path in the grader container
    [[ $1 != *:* ]] || die "$1 contains a colon, which a bind mount cannot name"
    mounts+=(-v "$1:$1${2:+:$2}")
}
for path in /dev /sys /run; do
    listed=
    for other in "${outermost[@]}"; do
        [[ $other != "$path" ]] || listed=1
    done
    [[ -n $listed ]] || bind "$path"
done
for path in "${outermost[@]}"; do
    bind "$path" rshared
done
for path in "${readonly_paths[@]}"; do
    covered=
    for other in "${outermost[@]}"; do
        ! inside "$path" "$other" || covered=1
    done
    [[ -n $covered ]] || bind "$path" ro
done

# Mount only grading inputs. Keep unrelated configuration and credentials out of the container.
source_tree=/opt/infracraftbench/source
inputs=$(python3 -B "$here/sources.py" "$task") || die "cannot select inputs for $task"
while IFS= read -r item; do
    mounts+=(--mount "type=bind,source=$root/$item,target=$source_tree/$item,readonly")
done <<< "$inputs"
mounts+=(--entrypoint "$source_tree/src/infracraftbench/runner/entrypoint.sh")

# The engine's client runs as a child, so that this command can map its status and stop the container:
# a client started through sudo does not take a signal from the caller, the engine stops it either way.
name="cb-grader-${task,,}-$$"
client= interrupted= stopping=
request() {    # Stop the container once the engine has created it.
    ( attempt=0
      while ((attempt++ < 900)) && [[ -d /proc/$client ]]; do
          "${engine[@]}" stop "$name" >/dev/null 2>&1
          sleep 1
      done ) &
}
stop() {
    interrupted=1
    [[ -z $stopping ]] || return 0
    stopping=1
    [[ -z $client ]] || request
}
trap stop TERM INT HUP
"${engine[@]}" run --pull=never --rm --name "$name" --label "org.infracraftbench.grader=$task" \
    --privileged --pid host --network host --ipc host --uts host --cgroupns host --stop-timeout 600 \
    "${mounts[@]}" "${environment[@]}" "$image_id" "${arguments[@]}" &
client=$!
# A request that came in before the client had started is acted on now.
[[ -z $stopping ]] || request
# A trapped signal interrupts wait; the client is then waited for again. Once it has been collected a
# further wait answers 127, and the status collected before stands.
status=2 last=
while :; do
    interrupted=
    wait "$client"; status=$?
    [[ -n $interrupted ]] || break
    last=$status
done
[[ $status != 127 || -z $last ]] || status=$last
if [[ -n $pull_only ]]; then
    [[ $status == 0 ]] || status=2
elif [[ $status != 0 && $status != 1 ]] || [[ -n $stopping ]] || [[ ! -f $out/result.json ]]; then
    status=2
fi
exit "$status"
