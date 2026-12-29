"""Check the assets and exercise the kernel and engine features of a run before the submission is touched.

Run as root on the evaluator's CPUs:

    python3 -B -m multinode.multinode_preflight --grading DIR --runtime-lock FILE --dataset DIR --scratch DIR

It exits 0 if this host can grade F3-D3. Otherwise its last output line says what is missing. The one
container it starts has the role preflight and holds nothing of the submission.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile

from cbtools.runtime.f3 import assets

from .multinode_audit_timing import AuditSendTrace
from .multinode_driver import case_cpu_pools
from .multinode_probe import mounted_environment
from .multinode_sandbox import Network, Node, run
from .multinode_storage import SharedStorage
from .multinode_trace import CheckpointParserTrace, CollectiveTrace, GlooTrace
from .multinode_traffic import BridgeTraffic


def check_assets(runtime, dataset, lock_file, grading):
    lock = json.loads(lock_file.read_text())
    problems = assets.verify_lock(runtime, dataset, lock)
    if problems:
        raise RuntimeError("; ".join(problems))
    for name, digest in json.loads((dataset / "manifest.json").read_text())["files"].items():
        if assets.sha256_file(dataset / name) != digest:
            raise RuntimeError("corpus file differs from its manifest: " + name)
    installed = assets.versions(runtime)
    if any(lock[key] != value for key, value in installed.items()):
        raise RuntimeError(f"installed runtime versions differ from the lock: {installed}")
    # The native grader runs under this interpreter and imports these packages only when a check needs them.
    run([assets.interpreter(runtime), "-B", "-c",
         "import sys; sys.path.insert(0, sys.argv[1]); import grader; grader.frozen_authoring(); "
         "import jsonschema, yaml, safetensors.torch", grading], timeout=300)


def check_node(runtime, dataset, lock_file, workload, scratch):
    """Start one empty node on the shared volume and attach every kernel observer once."""
    with tempfile.TemporaryDirectory(prefix="preflight-", dir=scratch) as path, ExitStack() as stack:
        root = Path(path)
        app = root / "app"
        app.mkdir()
        network = stack.enter_context(Network())
        network.add("controller")
        network.add("preflight")
        storage = stack.enter_context(SharedStorage(root / "storage", os.environ["CB_F3_D3_SHARED_PROXY"]))
        node = stack.enter_context(Node(root / "nodes", "preflight", network, app, workload, runtime, lock_file,
                                        dataset, storage.add_proxy("preflight"),
                                        cpuset=os.environ["CB_F3_D3_CPUSET"]))
        nodes = {"preflight": node}
        written = node.command("/usr/bin/python3", "-c", "open('/shared/preflight', 'w').write('x')")
        if written["exit_code"] != 0:
            raise RuntimeError("a node cannot write to the shared volume: " + written["stderr"][-400:])
        mounted_environment(nodes, runtime, json.loads(lock_file.read_text()), dataset, workload)
        network.hold_launch("preflight", 80, True)
        network.hold_launch("preflight", 80, False)
        packages = next((runtime / "venv/lib").glob("python*/site-packages"))
        library = packages / "torch/lib/libtorch_cpu.so"
        parser, = packages.glob("safetensors/_safetensors_rust*.so")
        stack.enter_context(GlooTrace(library, root / "gloo.trace"))
        stack.enter_context(CheckpointParserTrace(parser, root / "parser.trace"))
        stack.enter_context(CollectiveTrace(library, root / "collectives.trace"))
        stack.enter_context(AuditSendTrace(nodes, root / "audit-send.trace", trace_writes=True))
        stack.enter_context(BridgeTraffic(network.bridge, network.network, root / "traffic"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("grading", "runtime-lock", "dataset", "scratch"):
        parser.add_argument("--" + name, type=lambda s: Path(s).resolve(), required=True)
    args = parser.parse_args()
    try:
        if os.geteuid() != 0:
            raise RuntimeError("the node driver needs root for containers, network namespaces and tracefs")
        runtime = Path(os.environ["CB_F3_RUNTIME"]).resolve(strict=True)
        case_cpu_pools()
        check_assets(runtime, args.dataset, args.runtime_lock, args.grading)
        check_node(runtime, args.dataset, args.runtime_lock, args.grading / "oracle_workload", args.scratch)
    except Exception as error:
        print(" ".join(f"{type(error).__name__}: {error}".split()), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
