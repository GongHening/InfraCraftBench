#!/usr/bin/env bash
# Grade a submission of F1-D4 on this host, or without --submission the bundled reference.
#
#   test.sh --repo CHECKOUT --out DIR [--submission DIR]
#
# The adapter and hidden marker are in this directory. Everything this program
# writes is below DIR, except the tmpfs that holds the nodes' volumes, which is mounted next to DIR (or
# below CB_F1_D4_RUNTIME_ROOT) and removed at the end. The exit status is 0 for PASS, 1 for FAIL and 2
# when no required check failed but not all were observed; result.json is then always written. What the host
# and the grading assets must provide is checked before the submission is touched: exit status 3, no
# result.json, and a last line that says what is missing.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
task_dir=$(dirname "$here")
while (( $# )); do
    case "$1" in
      --repo) repo=$(realpath "$2"); shift 2 ;;
      --out) out=$(realpath -m "$2"); shift 2 ;;
      --submission) submission=$(realpath "$2"); shift 2 ;;
      *) printf 'unexpected argument %s\n' "$1" >&2; exit 2 ;;
    esac
done
: "${repo:?--repo required}" "${out:?--out required}"
# Without a submission the bundled reference is graded: the task's solution, put into a new directory.
bundled=0
if [[ -z ${submission:-} ]]; then
    bundled=1
    submission="$out/reference"
fi
image=${CB_F1_D4_IMAGE:-infracraftbench-f1-d4:single-host-v1}
tools=${CB_F1_D4_TOOLS:-"$out/tooling/bin"}
python=${CB_F1_D4_PYTHON:-/usr/bin/python3}
runtime_parent=${CB_F1_D4_RUNTIME_ROOT:-"$(dirname "$out")"}
run_id=${CB_SINGLE_HOST_RUN:-"f1-d4-$(date +%s)-$$"}
network="cb-f1-d4-$(printf '%s' "$run_id" | sha256sum | cut -c1-12)"
cidr=${CB_F1_D4_CIDR:-10.77.48.0/20}
export CB_SINGLE_HOST_RUN="$run_id"
read -r -a docker <<< "${CB_DOCKER:-docker}"
as_root=()
if (( EUID != 0 )); then as_root=(sudo -n); fi
native_docker=("${docker[@]}")
if [[ ${native_docker[0]##*/} == sudo ]]; then
    native_docker=("${native_docker[@]:2}")
fi
docker_options="${native_docker[*]:1}"
# The search path of native.py, which sudo starts with an empty environment.
root_path=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

mkdir -p "$out"
runtime=""
mounted=0
network_created=0
submission_started=0
refused="a preparation step before the submission failed; its message is above"
refuse() { refused=$1; exit 3; }
cleanup() {
    trap - EXIT INT TERM
    local clean=true leftovers name
    set +e
    if ! leftovers=$("${docker[@]}" ps -aq --filter "label=org.infracraftbench.run=$run_id"); then
        clean=false
    fi
    if [[ -n "$leftovers" ]]; then
        clean=false
        while IFS= read -r name; do "${docker[@]}" rm -f "$name"; done <<< "$leftovers"
    fi
    if (( network_created )); then
        "${docker[@]}" network rm "$network" >/dev/null || clean=false
    fi
    if (( mounted )); then
        "${as_root[@]}" umount "$runtime" || clean=false
    fi
    if [[ -n "$runtime" ]]; then rmdir "$runtime" || clean=false; fi
    if (( ! submission_started )); then
        printf 'F1-D4: %s\n' "$refused"
        exit 3
    fi
    printf '{"clean":%s,"network":"%s","run_id":"%s"}\n' "$clean" "$network" "$run_id" > "$out/cleanup.json"
    "$python" "$here/normalize.py" "${ICB_PAIR_PROFILE:-$here/profile.json}" "$out"
    exit $?
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---- the host and the grading assets
[[ ! -e "$out/native" && ! -e "$out/result.json" ]] || refuse "$out already contains F1-D4 evidence"
docker_bin=$(command -v "${native_docker[0]}") || refuse "the Docker client ${native_docker[0]} is missing"
"${docker[@]}" info >/dev/null || refuse "the Docker engine does not answer"
"${as_root[@]}" true || refuse "the grading program needs root or passwordless sudo"
for command in nsenter unshare nft tc ip mount umount iptables-restore mkfs.ext4 taskset timeout; do
    PATH=$root_path command -v "$command" >/dev/null || refuse "the command $command is missing"
done
"$python" -c 'import jsonschema, yaml' || refuse "$python has no jsonschema or yaml module"
cpus=$("$python" -c 'import os; print(*sorted(os.sched_getaffinity(0)))')
read -r -a cpus <<< "$cpus"
(( ${#cpus[@]} >= 18 )) || refuse "18 available logical CPUs are needed, this host offers ${#cpus[@]}"
sut_cpus=$(IFS=,; printf '%s' "${cpus[*]:0:10}")
grader_cpus=$(IFS=,; printf '%s' "${cpus[*]:10:8}")
# topology.yaml gives each of the five nodes 4096 MiB.
memory_kib=$(awk '$1 == "MemAvailable:" || $1 == "SwapFree:" { sum += $2 } END { printf "%d", sum }' /proc/meminfo)
(( memory_kib >= 20 << 20 )) || refuse "20 GiB of available memory and swap are needed, $(( memory_kib >> 20 )) GiB are free"
"$python" -c 'import ipaddress, sys; sys.exit(ipaddress.IPv4Network(sys.argv[1]).prefixlen > 22)' "$cidr" ||
    refuse "CB_F1_D4_CIDR=$cidr is not an IPv4 network of at least /22"
[[ -c /dev/fuse ]] || refuse "/dev/fuse is missing"
[[ -d $runtime_parent ]] || refuse "the directory $runtime_parent (CB_F1_D4_RUNTIME_ROOT) does not exist"
(( $(printf '%s' "$runtime_parent" | wc -c) <= 64 )) ||
    refuse "$runtime_parent is longer than 64 bytes, too long for the control sockets of the volumes (CB_F1_D4_RUNTIME_ROOT)"
# The fault injection of the links, tried in a network namespace of its own.
"${as_root[@]}" env PATH="$root_path" unshare --net bash -ec '
    ip link set lo up
    printf "table inet t {\n chain c { type filter hook output priority 0; policy accept; ip daddr { 192.0.2.1 } drop; }\n}\n" | nft -f -
    tc qdisc add dev lo root handle 1: prio bands 4
    tc qdisc add dev lo parent 1:4 handle 40: netem delay 20ms 5ms reorder 25% loss random 5%
    tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip dst 192.0.2.1/32 flowid 1:4
' || refuse "nftables, or the prio and netem queueing disciplines with the u32 filter, do not work on this host"
mkdir "$out/package"
cp -a "$task_dir/tests/package/." "$out/package/"
cp -a "$task_dir/environment/task" "$out/package/task"
cp -a "$task_dir/instruction.md" "$out/package/instruction.md"
if (( bundled )); then
    mkdir "$submission"
    "$task_dir/solution/solve.sh" "$submission"
fi
(
    cd "$out"
    find package -type f -print0 | sort -z | xargs -0 sha256sum
    cd "$here"
    sha256sum runtime/idfs.go runtime/Dockerfile materialize.py native.py normalize.py performance.json profile.json test.sh
) > "$out/evaluator.sha256"
if [[ ! -x "$tools/idnode" ]]; then
    "$here/runtime/prepare" "$repo" "$out/tooling" || refuse "the grading tools could not be built (CB_F1_D4_TOOLS names built ones)"
    tools="$out/tooling/bin"
fi
"$repo/infrastructure/loadgen/install-paired-idload" "$tools" "$out/paired-tools" --paired-idfs ||
    refuse 'the paired F1 tools could not be installed or verified'
tools="$out/paired-tools"
sha256sum "$tools"/{idfs,idnode,idload,idcheck} > "$out/tools.sha256"
runtime=$(mktemp -d "$runtime_parent/r.XXXXXXXX")
chmod 0755 "$runtime"
"${as_root[@]}" mount -t tmpfs -o size=48g,nosuid,nodev,mode=0755 tmpfs "$runtime" || refuse "cannot mount a tmpfs on $runtime"
mounted=1
"${as_root[@]}" "$python" "$here/materialize.py" "$out/package" "$here/canary.hidden.yaml" "$runtime/package" \
    --evidence "$out/materialized-package.sha256"
"${docker[@]}" network create --internal --subnet "$cidr" \
    --label "org.infracraftbench.run=$run_id" "$network" ||
    refuse "cannot create a Docker network on $cidr (CB_F1_D4_CIDR names another range)"
network_created=1
"${docker[@]}" network inspect "$network" > "$out/topology.json"
# One container with the limits of a node: the engine has the image, accepts the limits and sees the tmpfs.
"${docker[@]}" run --rm --label "org.infracraftbench.run=$run_id" --label org.infracraftbench.role=preflight \
    --network "$network" --cpuset-cpus "$sut_cpus" --memory 4096m --memory-swap 4096m --user 0 \
    -v "$runtime:/preflight:ro" "$image" test -s /preflight/package/tests/tests.yaml ||
    refuse "a container of $image (CB_F1_D4_IMAGE) with the limits of a node does not run, or does not see $runtime"

# ---- the submission: from here on every run ends with a result.json
submission_started=1
exec > >(tee "$out/bootstrap.log") 2>&1
printf 'SUT CPUs %s; grader CPUs %s\n' "$sut_cpus" "$grader_cpus"
touch "$out/containers.jsonl"
probe=()
if [[ -n ${ICB_PAIR_PROFILE:-} ]]; then
    [[ $bundled == 1 && ${ICB_PAIR_SIDE:-} == reference ]] || exit 2
    probe=(--tests "${ICB_PAIR_CHECKS:?}")
elif [[ -n ${CB_F1_D4_BOOTSTRAP_PROBE:-} ]]; then
    probe=(--tests "$CB_F1_D4_BOOTSTRAP_PROBE")
fi
set +e
"${as_root[@]}" env PYTHONPATH="$repo/infrastructure" CB_REPO_ROOT="$repo" \
    PATH="$here/bin:$root_path" \
    CB_GRADE_TIMEOUT_S="${CB_GRADE_TIMEOUT_S:-}" CB_F1_D4_ELAPSED_S="$SECONDS" \
    CB_IDD_BASE="$runtime" CB_NODE_IMAGE="$image" CB_BUILD_IMAGE="$image" \
    CB_F1_D4_NETWORK="$network" CB_F1_D4_CIDR="$cidr" \
    CB_F1_D4_RECEIPT="$out/containers.jsonl" CB_SINGLE_HOST_RUN="$run_id" \
    CB_F1_D4_DOCKER_BIN="$docker_bin" CB_F1_D4_DOCKER_OPTIONS="$docker_options" \
    "$python" -B "$here/native.py" --task "$runtime/package" --submission "$submission" \
    --out "$out/native" --tools-bin "$tools" --sut-cpus "$sut_cpus" --grader-cpus "$grader_cpus" \
    --backend containers --build docker --canary record "${probe[@]}"
exit $?
