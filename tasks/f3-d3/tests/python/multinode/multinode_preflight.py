"""Check the assets and exercise the kernel and engine features of a run before the submission is touched.

Run as root on the evaluator's CPUs:

    python3 -B -m multinode.multinode_preflight --grading DIR --runtime-lock FILE --dataset DIR --scratch DIR

It exits 0 if this host can grade F3-D3. Otherwise its last output line says what is missing. The one
container it starts has the role preflight and holds nothing of the submission.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile
import time

from . import assets
from .multinode_audit_timing import AuditSendTrace
from .multinode_driver import case_cpu_pools
from .multinode_launch import LaunchRelay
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
         "import sys; sys.path.insert(0, sys.argv[1]); import grader; "
         "import jsonschema, yaml, safetensors.torch", grading], timeout=300)


def check_launch(node):
    """Exercise the same REDIRECT, namespace, destination lookup and TCP_INFO reads on an empty node."""
    endpoint = node.net.addresses[node.name], 18080
    # Both endpoints are on the preflight node. Its participant UID takes
    # the redirected path; the evaluator's connection reaches the listener.
    probe = r"""
import socket, sys
address = sys.argv[1], int(sys.argv[2])
request = b"POST /launch HTTP/1.1\r\nHost: preflight\r\nContent-Length: 4\r\n\r\ntest"
with socket.socket() as server:
    server.bind(address)
    server.settimeout(8)
    server.listen()
    with socket.create_connection(address, timeout=8) as client:
        client.sendall(request)
        with server.accept()[0] as worker:
            worker.settimeout(8)
            if worker.makefile("rb").read(len(request)) != request:
                raise RuntimeError("the relay changed the launch bytes")
            worker.sendall(b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n")
            if not client.makefile("rb").readline().startswith(b"HTTP/1.1 409"):
                raise RuntimeError("the relay lost the worker's refusal")
"""
    with LaunchRelay(node, {node.name: endpoint}).observing() as relay, ThreadPoolExecutor(1) as pool:
        with relay.armed(1) as hold:
            command = pool.submit(node.command, "/usr/bin/python3", "-c", probe, *endpoint, timeout=15)
            if not hold.captured.wait(8):
                raise RuntimeError("preflight did not observe a redirected /launch")
            hold.send.set()
            if not hold.delivered.wait(5) or hold.sent["sha256"] != hold.original["sha256"]:
                raise RuntimeError(hold.problem or "preflight launch was not acknowledged")
            result = command.result()
            if result["exit_code"]:
                raise RuntimeError("the launch relay probe failed: " + result["stderr"][-400:])


def check_freezer(node):
    freezer = node.cg / "cgroup.freeze"
    try:
        freezer.write_text("1")
        until = time.monotonic() + 5
        while "frozen 1" not in (node.cg / "cgroup.events").read_text().splitlines():
            if time.monotonic() > until:
                raise RuntimeError("the preflight node did not freeze")
            time.sleep(.01)
    finally:
        freezer.write_text("0")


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
                                        local_data=storage.add_proxy("preflight", local=True),
                                        cpuset=os.environ["CB_F3_D3_CPUSET"]))
        nodes = {"preflight": node}
        written = node.command("/usr/bin/python3", "-c", "open('/shared/preflight', 'w').write('x')")
        if written["exit_code"] != 0:
            raise RuntimeError("a node cannot write to the shared volume: " + written["stderr"][-400:])
        write = node.command("/usr/bin/python3", "-c",
                             "import os; f=open('/data/test', 'wb', buffering=0); "
                             "f.write(b'kept'); os.fsync(f.fileno()); f.write(b'lost'); f.close()")
        if write["exit_code"] != 0:
            raise RuntimeError("a node cannot write to local storage: " + write["stderr"][-400:])
        evidence = storage.restore_local("preflight")
        read = node.command("/usr/bin/python3", "-c", "print(open('/data/test').read())")
        if read["stdout"].strip() != "kept" or len(evidence["restored"]) != 1:
            raise RuntimeError("the local volume did not retain exactly its flushed bytes")
        mounted_environment(nodes, runtime, json.loads(lock_file.read_text()), dataset, workload)
        network.hold_launch("preflight", 80, True)
        network.hold_launch("preflight", 80, False)
        check_launch(node)
        check_freezer(node)
        packages = next((runtime / "venv/lib").glob("python*/site-packages"))
        library = packages / "torch/lib/libtorch_cpu.so"
        parser, = packages.glob("safetensors/_safetensors_rust*.so")
        stack.enter_context(GlooTrace(library, root / "gloo.trace"))
        stack.enter_context(CheckpointParserTrace(parser, root / "parser.trace"))
        stack.enter_context(CollectiveTrace(library, root / "collectives.trace"))
        stack.enter_context(AuditSendTrace(nodes, root / "audit-send.trace", trace_writes=True,
                                           trace_launches=True))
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
