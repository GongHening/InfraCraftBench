#!/usr/bin/env bash
# Grade F1-D3 with its own profile, checks and reference.
#
# Exit status 3, with the reason on the last line, means that this host cannot grade the task; nothing of the
# submission has been used by then. Once the evaluator runs, every way out writes result.json from the verdicts
# it has saved so far (result.py), and the exit status is 0 for PASS, 1 for FAIL and 2 for INCONCLUSIVE.
# With --bootstrap, build and deploy only. No check or score is produced.
set -euo pipefail

# What the virtual volume needs from the host, checked before anything of the submission runs. Exit code 3
# means that this host cannot grade the task.
missing() { printf 'F1-D3: %s\n' "$1" >&2; exit 3; }
[[ -c /dev/fuse ]] || missing '/dev/fuse is missing'
volumes=${CB_F1_D3_VOLUME_ROOT:-/dev/shm}
[[ -d $volumes && -w $volumes ]] || missing "$volumes (CB_F1_D3_VOLUME_ROOT) is not a writable directory"
case "$(stat -f -c '%T' "$volumes")" in
    tmpfs|ext2/ext3) ;;  # stat gives ext4 the name of its older versions
    *) missing "$volumes (CB_F1_D3_VOLUME_ROOT) is on neither tmpfs nor ext4" ;;
esac
# REQ-F1-SNP-007 allows up to 3 GiB plus 256 MiB after writes stop. F1-D3-FLT-017 may add
# another snapshot and log 1.2 GiB of concurrent PUTs before the previous files are reclaimed.
(($(df --output=avail -B1 "$volumes" | tail -n 1) >= 6 << 30)) ||
    missing "$volumes (CB_F1_D3_VOLUME_ROOT) has less than 6 GiB available"
previous=
for argument in "$@"; do
    # The control socket is OUT/runtime/run/<deployment>/n1/idfs.sock, and a socket address holds 107 bytes.
    if [[ $previous == --out ]] && (($(realpath -m "$argument" | wc -c) - 1 > 67)); then
        missing "the output path $argument is longer than 67 bytes, too long for the control socket of the volume"
    fi
    previous=$argument
done

adapter=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
task_id=F1-D3
refuse() { printf '%s: %s\n' "$task_id" "$1" >&2; exit 3; }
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
[[ -n ${CB_F1_KIT:-} ]] || refuse 'CB_F1_KIT does not name the assembled F1 kit'
selected=$(dirname "$adapter")
kit=$(realpath "$CB_F1_KIT")
# Preserve the node agent from the kit and install the paired workload, history checker and virtual volume.
mkdir "$out/paired-kit"
"$repo/infrastructure/loadgen/install-paired-idload" "$kit/bin" "$out/paired-kit/bin" --paired-idfs ||
    refuse 'the paired F1 tools could not be installed or verified'
(cd "$out/paired-kit" && sha256sum bin/{idnode,idcheck,idfs,idload}) > "$out/paired-tools.sha256"
read -r -a engine <<< "${CB_DOCKER:-docker}"
docker_bin=$(command -v docker) || refuse 'the docker client is missing'
socket=/var/run/docker.sock
for ((i=0;i<${#engine[@]};i++)); do
    if [[ ${engine[i]} == --host && ${engine[i+1]:-} == unix://* ]]; then
        socket=${engine[i+1]#unix://}
    fi
done
run_id=${CB_SINGLE_HOST_RUN:-f1-storage-$(date +%s)-$$}
net=$(printf '%s' "$run_id" | sha256sum | cut -c1-16)
net="f1-storage-$net"
eval_name="$net-evaluator"
label="org.infracraftbench.run=$run_id"
volume_root= evaluator=
node_image=${CB_NODE_IMAGE:-infracraftbench-node:dev}
build_image=${CB_BUILD_IMAGE:-infracraftbench-build:dev}
"${engine[@]}" image inspect --format '{{json .Id}}' "$node_image" "$build_image" > "$out/images.jsonl" ||
    refuse "the images $node_image and $build_image are not both on this host"
cleanup() {
    local rc=$? ids networks mounts
    set +e
    ids=$("${engine[@]}" ps -aq --filter "label=$label")
    if [[ -n $ids ]]; then
        xargs -r "${engine[@]}" rm -f <<< "$ids" >> "$out/cleanup.log"
    fi
    "${engine[@]}" network rm "$net" >> "$out/cleanup.log" 2>&1
    ids=$("${engine[@]}" ps -aq --filter "label=$label")
    networks=$("${engine[@]}" network ls -q --filter "label=$label")
    printf 'remaining containers: %s\nremaining networks: %s\n' "$ids" "$networks" >> "$out/cleanup.log"
    mounts=$(awk -v prefix="$out/runtime/" 'index($5, prefix)==1 {print $5}' /proc/self/mountinfo)
    if [[ -n $mounts ]]; then
        printf 'unexpected virtual-volume mounts: %s\n' "$mounts" >> "$out/cleanup.log"
        while IFS= read -r mount; do sudo -n umount -l "$mount" >> "$out/cleanup.log" 2>&1; done <<< "$mounts"
    fi
    if [[ -n $volume_root ]]; then
        sudo -n rm -rf -- "$volume_root"
    fi
    rm -rf -- "$out/docker-cli"
    if [[ -n $bootstrap ]]; then
        [[ -z $ids && -z $networks && -z $mounts ]] || rc=2
    elif [[ -n $evaluator ]]; then
        python3 "$adapter/result.py" "${ICB_PAIR_PROFILE:-$selected/tests/profile.json}" "$out"
        rc=$?
    elif ((rc != 3)); then
        refuse 'this host could not prepare the run; the lines above name the step that failed'
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 2' INT TERM
# The engine resolves a bind-mount source on its own host. This program may run from a grader image, whose
# docker CLI is not a file of that host, so the evaluator gets a copy below the output directory instead.
mkdir "$out/docker-cli"
install -m 0755 "$docker_bin" "$out/docker-cli/docker"
docker_bin="$out/docker-cli/docker"
# The evaluator uses only this task and the runtime library.
mkdir -p "$out/source/infrastructure" "$out/source/tasks/f1-d3/tests"
cp -a "$repo/infrastructure/cbtools" "$out/source/infrastructure/"
cp -a "$adapter/"{evaluate.py,cluster.py,native_coverage.py,native_grader,profile.json} "$out/source/tasks/f1-d3/tests/"
mkdir "$out/package"
cp -a "$selected/tests/package/." "$out/package/"
cp -a "$selected/environment/task" "$out/package/task"
cp -a "$selected/instruction.md" "$out/package/instruction.md"
chmod -R u=rwX,go=rX "$out/package"
# Without a submission the bundled reference is graded: the task's solution, put into a new directory.
if [[ -z $submission ]]; then
    mkdir "$out/reference"
    "$selected/solution/solve.sh" "$out/reference"
fi
"${engine[@]}" network create --internal --label "$label" "$net" > "$out/network.id"
subnet=$("${engine[@]}" network inspect -f '{{(index .IPAM.Config 0).Subnet}}' "$net")
"${engine[@]}" network inspect "$net" > "$out/network.json"
args=()
volume_root=$(mktemp -d "${CB_F1_D3_VOLUME_ROOT:-/dev/shm}/cb-f1-d3.XXXXXXXX")
stat -f -c '%T' "$volume_root" > "$out/volume-backend.txt"
args+=(-v "$volume_root:$volume_root" -e "CB_F1_D3_VOLUME_DIR=$volume_root")
if [[ -n $submission ]]; then
    args+=(-v "$submission:/submission:ro" -e CB_F1_SUBMISSION=/submission)
fi
evaluator_options=(--init --network "$net" --label "$label" --read-only --memory 24g --pids-limit 4096
    --ulimit nofile=1048576:1048576 --sysctl "net.ipv4.ip_local_port_range=1024 65535"
    --tmpfs /tmp:size=256m,mode=1777 -v "$out:$out" -v "$kit:$kit:ro"
    -v "$docker_bin:/usr/bin/docker:ro" -v "$socket:/var/run/docker.sock"
    -e "CB_F1_KIT=$out/paired-kit" -e "CB_F1_TRIAL=$out" -e "CB_F1_SUBNET=$subnet" -e "CB_IDD_BASE=$out/runtime"
    -e "CB_REPO_ROOT=$out/source" -e "CB_SINGLE_HOST_RUN=$run_id" -e "CB_F1_NETWORK=$net"
    -e "CB_NODE_IMAGE=$node_image" -e "CB_BUILD_IMAGE=$build_image" -e "PYTHONPATH=$out/source/infrastructure:$kit/python"
    -e PYTHONDONTWRITEBYTECODE=1 "${args[@]}" "$node_image")
"${engine[@]}" run --rm --name "$net-preflight" --label org.infracraftbench.role=preflight "${evaluator_options[@]}" \
    python3 "$out/source/tasks/f1-d3/tests/evaluate.py" --preflight > "$out/preflight.log" 2>&1 ||
    refuse "$(tail -n 1 "$out/preflight.log")"
if [[ -n ${ICB_PAIR_PROFILE:-} ]]; then
    [[ -z $submission && ${ICB_PAIR_SIDE:-} == reference ]] || exit 2
    cp "$ICB_PAIR_PROFILE" "$out/source/tasks/f1-d3/tests/profile.json"
fi
evaluator="$("${engine[@]}" run -d --name "$eval_name" --label org.infracraftbench.role=evaluator \
    "${evaluator_options[@]}" sleep infinity)"
printf '{"name":"%s","role":"evaluator","id":"%s"}\n' "$eval_name" "$evaluator" > "$out/containers.jsonl"
set +e
# The supervisor ends the adapter after this many seconds, by default twelve hours, and then no check counts.
# The evaluator gets 95 % of them, so that a submission which hangs keeps the verdicts it has.
timeout -k 30 "$((${CB_GRADE_TIMEOUT_S:-43200} * 95 / 100))" \
    "${engine[@]}" exec -e "CB_F1_BOOTSTRAP=$bootstrap" "$eval_name" bash -c '
    set -euo pipefail
    mkdir -p "$CB_IDD_BASE"
    cat /proc/sys/net/ipv4/ip_local_port_range > "$CB_F1_TRIAL/evaluator-port-range.txt"
    options=()
    if [[ -n ${CB_F1_SUBMISSION:-} ]]; then options+=(--submission "$CB_F1_SUBMISSION"); fi
    if [[ -n $CB_F1_BOOTSTRAP ]]; then options+=("$CB_F1_BOOTSTRAP"); fi
    exec python3 "$CB_REPO_ROOT/tasks/f1-d3/tests/evaluate.py" "${options[@]}"
' > "$out/driver.log" 2>&1
exit "$?"
