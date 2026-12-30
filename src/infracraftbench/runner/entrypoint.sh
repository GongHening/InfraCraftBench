#!/usr/bin/env bash
# Entry point for all tasks, mounted read-only by icb grade.
#
#   --task ID --out DIR [--submission DIR] [--full]
#   --task ID --pull-only
#
# Bind mounts passed on to sibling containers must resolve to the same paths
# on the host. Stage one private copy next to DIR for the entire run.
#
# The grading program runs as CB_UID:CB_GID (default 1000:1000) with passwordless sudo, as it does on a
# host. When grading, the exit status is 0 for a valid PASS and 1 for a valid FAIL, both only together
# with DIR/result.json, and 2 for everything else; --pull-only ends with 0 or 2. On SIGTERM, SIGINT,
# SIGHUP or SIGQUIT the grading program is told to stop and waited for, so that it removes the task's
# containers before this container ends.
set -uo pipefail

die() { printf 'grader: %s\n' "$*" >&2; exit 2; }
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }

# A stop request goes on to the program this script runs, as SIGTERM, and the program is waited for, so
# that it can remove its containers before this container ends. Before a program runs, the request is
# remembered and ends the set-up at its next step.
child= interrupted= stopped= status=2
forward() {
    interrupted=1 stopped=1
    [[ -z $child ]] || kill -TERM "$child" 2>/dev/null || true
}
trap forward TERM INT HUP QUIT
supervise() {    # run a command to its end and leave its exit status in $status
    local last=
    [[ -z $stopped ]] || { status=2; return 0; }
    "$@" &
    child=$!
    [[ -z $stopped ]] || kill -TERM "$child" 2>/dev/null || true
    # A signal interrupts wait, and the program is waited for again. Once it has been collected a further
    # wait answers 127, and the status collected before stands.
    while :; do
        interrupted=
        wait "$child"; status=$?
        [[ -n $interrupted ]] || break
        last=$status
    done
    [[ $status != 127 || -z $last ]] || status=$last
    child=
}

source_tree=/opt/infracraftbench/source
task= out= submission= pull_only= full=
while (($#)); do
    case "$1" in
        --task|--out|--submission)
            (($# >= 2)) && [[ -n $2 ]] || die "$1 needs a value"
            case "$1" in
                --task) task=${2^^} ;;
                --out) out=$2 ;;
                --submission) submission=$2 ;;
            esac
            shift 2 ;;
        --pull-only) pull_only=1; shift ;;
        --full) full=1; shift ;;
        --versions) cat /opt/infracraftbench/grader/versions.txt; exit 0 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown argument $1" ;;
    esac
done
[[ $task =~ ^[A-Z0-9][A-Z0-9_-]*$ ]] || die "--task must name a task"
[[ -f $source_tree/tasks/${task,,}/task.toml ]] || die "unknown task $task"
[[ -z $full || -f $source_tree/tasks/${task,,}/tests/grading/matrix_config.py ]] || die "$task has no full matrix"
((EUID == 0)) || die "start the container as root; the grading program itself runs as CB_UID:CB_GID"
[[ -S /var/run/docker.sock ]] || die "the host's /run with docker.sock is not mounted"
docker version --format '{{.Server.Version}}' >/dev/null || die "the Docker engine does not answer"

if [[ -n $pull_only ]]; then
    supervise env CB_DOCKER=docker PYTHONPATH="$source_tree/src" \
        python3 -B -m infracraftbench.runner.launch --task "$task" --pull-only
    [[ $status == 0 && -z $stopped ]] || exit 2
    exit 0
fi
[[ $out == /* ]] || die "--out must be an absolute path"
parent=$(dirname "$out")
[[ -d $parent ]] || die "$parent is not mounted in the grader container"
[[ ! -e $out ]] || die "--out must name a new directory"
if [[ -n $submission ]]; then
    [[ $submission == /* && -e $submission ]] || die "--submission must be an absolute path mounted in the grader container"
fi

# The grading program runs as the caller, with sudo for what needs root.
uid=${CB_UID:-1000} gid=${CB_GID:-1000}
[[ $uid =~ ^[0-9]+$ && $gid =~ ^[0-9]+$ ]] || die "CB_UID and CB_GID must be numeric"
as_user=()
if ((uid != 0)); then
    getent group "$gid" >/dev/null || groupadd --gid "$gid" grader || die "cannot create group $gid"
    name=$(getent passwd "$uid" | cut -d: -f1 || true)
    if [[ -z $name ]]; then
        name=grader
        useradd --uid "$uid" --gid "$gid" --no-create-home --home-dir /nonexistent --shell /bin/bash "$name" \
            || die "cannot create the account $uid:$gid"
    fi
    printf '%s ALL=(ALL:ALL) NOPASSWD: ALL\n' "$name" > /etc/sudoers.d/grader
    chmod 0440 /etc/sudoers.d/grader
    # Files that root creates for the grading program are often readable by group 0 only. The account can
    # become root anyway; membership makes those files readable whatever groups the caller has on the host.
    usermod --append --groups root "$name" || die "cannot add $name to group 0"
    as_user=(setpriv --reuid "$uid" --regid "$gid" --init-groups)
fi

stage=$(mktemp -d "$parent/.cb-grader.XXXXXXXX") || die "cannot create a directory in $parent"
# Mount points below the given directories, deepest first. Nothing is mounted there once a run has ended
# in order; what an interrupted or failed adapter left would stay mounted on the host, because the
# directories are shared with it, and would keep their files from being removed.
mounted_below() {
    local directory
    for directory in "$@"; do
        awk -v dir="$directory" '{ point = $5; gsub(/\\040/, " ", point); if (index(point, dir "/") == 1) print point }' \
            /proc/self/mountinfo
    done | sort -r
}
release() {
    local point
    while IFS= read -r point; do
        [[ -n $point ]] || continue
        if umount -- "$point" 2>/dev/null || umount --lazy -- "$point" 2>/dev/null; then
            printf 'grader: unmounted %s, which the run left mounted\n' "$point" >&2
        else
            printf 'grader: %s is still mounted\n' "$point" >&2
        fi
    done < <(mounted_below "$@")
}
cleanup() {
    trap '' TERM INT HUP QUIT
    if [[ -n $child ]]; then
        kill -TERM "$child" 2>/dev/null || true
        wait "$child" 2>/dev/null || true
    fi
    release "$out" "$stage"
    rm -rf --one-file-system -- "$stage"
}
trap cleanup EXIT

# The same path must name the same directory on the host: a container started through the engine has to
# see what this container writes there. The probe uses --mount, which fails when the host has no such
# directory; -v would create one there.
image=${CB_GRADER_IMAGE:-}
if [[ -z $image ]]; then
    self=$(sed -n 's#.*docker-\([0-9a-f]\{64\}\)\.scope.*#\1#p; s#.*/docker/\([0-9a-f]\{64\}\).*#\1#p' /proc/self/cgroup | head -1)
    [[ -z $self ]] || image=$(docker inspect --format '{{.Image}}' "$self" 2>/dev/null || true)
fi
[[ -n $image ]] || die "cannot identify this image; set CB_GRADER_IMAGE"
printf '%s\n' "$stage" > "$stage/marker"
seen=$(docker run --pull=never --rm --network none --entrypoint /bin/cat \
    --mount "type=bind,source=$stage,target=/probe,readonly" "$image" /probe/marker 2>/dev/null || true)
[[ $seen == "$stage" ]] || die "$parent is not the host's $parent; start the image with icb grade"

"$source_tree/src/infracraftbench/runner/stage.sh" "$stage/repo" "$task" || die "cannot stage $task"
if [[ -n $full ]]; then
    python3 -B "$stage/repo/tasks/${task,,}/tests/grading/matrix_config.py" --install-full || die "cannot expand $task"
fi
mkdir "$stage/home" && chown -R "$uid:$gid" "$stage" || die "cannot stage the checkout in $parent"

command=(python3 -B -m infracraftbench.runner.launch --task "$task" --out "$out")
[[ -z $submission ]] || command+=(--submission "$submission")
[[ -z $stopped ]] || die "interrupted before grading started"
supervise "${as_user[@]}" env HOME="$stage/home" CB_DOCKER="sudo -n docker" \
    PYTHONPATH="$stage/repo/src" PYTHONDONTWRITEBYTECODE=1 "${command[@]}"
if [[ $status != 0 && $status != 1 ]] || [[ -n $stopped ]] || [[ ! -f $out/result.json ]]; then
    status=2
fi
exit "$status"
