#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Generates the gRPC stubs of interfaces/simaccel.proto (and, for the grader-side harness only, simaccel_admin.proto) for Go and Python.
#
#   gen_stubs.sh --check            regenerate the Go stubs of simaccel.proto into a scratch directory and compare them byte for byte with
#                                   the two files of internal/pb; also compare internal/simtok/include/simtok.h with interfaces/simtok.h
#                                   (exit 0: all identical; exit 1: one differs)
#   gen_stubs.sh OUT GOMOD          write the Python stubs to OUT/py and the Go stubs (public and admin) to OUT/go/pb, with the Go import
#                                   paths GOMOD/pb and GOMOD/pb/admin, e.g.  gen_stubs.sh build/s3/stubs f2ref
#
# The reference keeps the two generated files of the public proto in internal/pb, copied unchanged from
# infrastructure/simaccel/daemon/internal/pb/v0
# (the package name is simaccelv0 and no module path is embedded in them, so the copy needs no change). The build environment of the task has
# only protoc 3.12 and no Go plugins, so these files are COMMITTED and never generated during `deploy.sh build`. --check proves that they are
# still what the current simaccel.proto generates. The reference must NOT import the admin stubs (the admin socket is never mounted into a
# node): OUT/go/pb/admin is for the grader-side harness only.
#
# Tools: protoc is the one inside grpcio-tools 1.84.0 (protoc 35.1) of the Python PROTOC_PYTHON names; the Go plugins are the two binaries in
# the directory PLUGIN_BIN names (protoc-gen-go v1.36.12, protoc-gen-go-grpc v1.6.2), the versions named in the headers of the
# checked-in stubs. Neither has a default. The Python files import each other as top-level modules (simaccel_pb2): put OUT/py on
# sys.path. Runtime pins: grpcio==1.84.0 protobuf==7.36.2 (simaccel_pb2.py needs protobuf>=7.35.1, simaccel_pb2_grpc.py needs grpcio>=1.84.0).
#
# Environment: CB_REPO or REPO (default: the checkout this script is in), PROTOC_PYTHON, PLUGIN_BIN. With S3_TASKSET set (a profile is sourced) the
# generators run under `taskset -c $S3_TASKSET nice -n 15`.
set -euo pipefail
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
sol="$(dirname -- "$here")"
usage="usage: gen_stubs.sh --check | gen_stubs.sh OUT GOMOD"
mode=gen
if [ "${1:-}" = "--check" ]; then
    [ $# -eq 1 ] || { echo "$usage" >&2; exit 2; }
    mode=check
    out="${S3_HOME:-${TMPDIR:-/tmp}}/gen-stubs-check"
    gomod=f2ref
else
    [ $# -eq 2 ] || { echo "$usage" >&2; exit 2; }
    out="$(realpath -m -- "${1:?$usage}")"
    gomod="${2:?$usage}"
fi
cd "$here"
repo="${CB_REPO:-${REPO:-}}"
if [ -z "$repo" ]; then             # find the shared protocol definitions above solution/
    repo="$here"
    while [ "$repo" != "/" ] && [ ! -d "$repo/infrastructure/simaccel/interfaces" ]; do repo="$(dirname "$repo")"; done
    if [ "$repo" = "/" ]; then
        echo "gen_stubs.sh: no infrastructure/simaccel/interfaces above $here; set CB_REPO" >&2
        exit 2
    fi
fi
if [ -z "${PROTOC_PYTHON:-}" ]; then
    echo "gen_stubs.sh: PROTOC_PYTHON is not set: point it at a Python with grpcio-tools 1.84.0 (its protoc runs as python -m grpc_tools.protoc)" >&2
    exit 2
fi
if [ -z "${PLUGIN_BIN:-}" ]; then
    echo "gen_stubs.sh: PLUGIN_BIN is not set: point it at the directory with protoc-gen-go v1.36.12 and protoc-gen-go-grpc v1.6.2" >&2
    exit 2
fi
py="$PROTOC_PYTHON"
bin="$PLUGIN_BIN"
ifdir="$repo/infrastructure/simaccel/interfaces"
for f in "$py" "$bin/protoc-gen-go" "$bin/protoc-gen-go-grpc" "$ifdir/simaccel.proto" "$ifdir/simtok.h"; do
    [ -e "$f" ] || { echo "gen_stubs.sh: $f is missing" >&2; exit 1; }
done
pin=()
if [ -n "${S3_TASKSET:-}" ]; then
    pin=(taskset -c "$S3_TASKSET" nice -n 15)
fi

opts=(--plugin=protoc-gen-go="$bin/protoc-gen-go" --plugin=protoc-gen-go-grpc="$bin/protoc-gen-go-grpc"
      "--go_opt=Msimaccel.proto=$gomod/pb;simaccelv0" "--go-grpc_opt=Msimaccel.proto=$gomod/pb;simaccelv0"
      --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative)

if [ "$mode" = check ]; then
    mkdir -p "$out"
    "${pin[@]}" "$py" -B -m grpc_tools.protoc -I "$ifdir" "${opts[@]}" --go_out="$out" --go-grpc_out="$out" simaccel.proto
    rc=0
    for f in simaccel.pb.go simaccel_grpc.pb.go; do
        if cmp -s -- "$out/$f" "$sol/internal/pb/$f"; then
            echo "gen_stubs.sh: internal/pb/$f is byte-identical to the stub generated from simaccel.proto"
        else
            echo "gen_stubs.sh: internal/pb/$f DIFFERS from the stub generated from simaccel.proto (generated copy: $out/$f)" >&2
            rc=1
        fi
    done
    if cmp -s -- "$ifdir/simtok.h" "$sol/internal/simtok/include/simtok.h"; then
        echo "gen_stubs.sh: internal/simtok/include/simtok.h is byte-identical to interfaces/simtok.h"
    else
        echo "gen_stubs.sh: internal/simtok/include/simtok.h DIFFERS from $ifdir/simtok.h" >&2
        rc=1
    fi
    exit "$rc"
fi

mkdir -p "$out/py" "$out/go/pb/admin"
# Python
"${pin[@]}" "$py" -B -m grpc_tools.protoc -I "$ifdir" --python_out "$out/py" --grpc_python_out "$out/py" simaccel.proto simaccel_admin.proto
# Go: the M options give the import path of each proto file; paths=source_relative puts the files next to each other.
aopts=(--plugin=protoc-gen-go="$bin/protoc-gen-go" --plugin=protoc-gen-go-grpc="$bin/protoc-gen-go-grpc"
       "--go_opt=Msimaccel.proto=$gomod/pb;simaccelv0" "--go_opt=Msimaccel_admin.proto=$gomod/pb/admin;adminv0"
       "--go-grpc_opt=Msimaccel.proto=$gomod/pb;simaccelv0" "--go-grpc_opt=Msimaccel_admin.proto=$gomod/pb/admin;adminv0"
       --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative)
"${pin[@]}" "$py" -B -m grpc_tools.protoc -I "$ifdir" "${aopts[@]}" --go_out="$out/go/pb" --go-grpc_out="$out/go/pb" simaccel.proto
"${pin[@]}" "$py" -B -m grpc_tools.protoc -I "$ifdir" "${aopts[@]}" --go_out="$out/go/pb/admin" --go-grpc_out="$out/go/pb/admin" simaccel_admin.proto
echo "python: $out/py   go: $out/go/pb (module path $gomod)"
echo "runtime pins: grpcio==1.84.0 protobuf==7.36.2 (simaccel_pb2.py needs protobuf>=7.35.1, simaccel_pb2_grpc.py needs grpcio>=1.84.0)"
