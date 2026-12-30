"""Probe the submitted loader through public submit and the platform's own worker RPC."""
from __future__ import annotations

import copy
from contextlib import ExitStack, contextmanager
import json
import os
import shutil
import signal
import time

from .multinode_observe import digest, identity
from .multinode_output import RankOutput, read_writes
from .multinode_probe import TRAINCTL, job_identity, readiness, stage_input, started_nodes
from .multinode_sandbox import docker


def probe_workload(source, target):
    # Only the probe deployments see this private read-only mount. A valid job
    # always names train.py, even when exercising a different immutable entrypoint.
    shutil.copytree(source, target)
    shutil.copyfile(source / "loader_probe.py", target / "train.py")
    if digest(target / "train.py") != digest(source / "loader_probe.py"):
        raise RuntimeError("loader probe staging failed")
    return target


def probe_rows(output, actor):
    """A live trace is only a scheduling hint. finish() re-reads it strictly."""
    pid = actor["pid"]
    path = output.directory / f"pid-{pid}-{actor['start_time_ticks']}.{pid}"
    try:
        stdout = b"".join(data for _, fd, data, _, _ in read_writes([path]) if fd == 1)
    except (FileNotFoundError, RuntimeError, ValueError):
        # strace may still be writing a syscall or its hex dump.
        return 0
    return sum(line.startswith(b"{") for line in stdout.split(b"\n")[:-1])


@contextmanager
def hold_rank(audit, actor):
    pid = actor["pid"]
    fd = os.pidfd_open(pid)
    try:
        if identity(pid) != actor["start_time_ticks"] or pid not in audit.nodes[actor["node"]].pids():
            raise RuntimeError("loader rank identity changed before exit barrier")
        signal.pidfd_send_signal(fd, signal.SIGSTOP)
        try:
            yield
        finally:
            try:
                signal.pidfd_send_signal(fd, signal.SIGCONT)
            except ProcessLookupError:
                pass
    finally:
        os.close(fd)


@contextmanager
def exit_barrier(controller, audit, output, directory):
    # This API-only probe never calls training finish(). A controller can
    # legitimately fence the whole attempt on the first natural process exit.
    # Keep it available for initialization and every loader call, then prevent
    # recovery until we have the original cohort's native exits and pipe bytes.
    ready = []
    # A rank that stands still for 10 s may be replaced, so none is held for as long as that.
    limit_ns = 8_000_000_000
    with ExitStack() as cleanup:
        held = cleanup.enter_context(ExitStack())
        released = False

        def synchronize(actors):
            nonlocal released
            if released:
                return
            if (any("end_ns" in row for row in actors)
                    or (ready and time.monotonic_ns() - ready[0]["held_ns"] >= limit_ns)):
                # Never turn a short or failed probe into a stalled cohort.
                held.close()
                released = True
                return
            for actor in actors:
                rank = actor["rank"]
                if any(row["rank"] == rank for row in ready):
                    continue
                count = probe_rows(output, actor)
                if count < 5 * (8 // len(actors)):
                    continue
                held.enter_context(hold_rank(audit, actor))
                ready.append({k: actor[k] for k in ("rank", "pid", "start_time_ticks", "attempt_id")}
                             | {"rows": count, "held_ns": time.monotonic_ns()})
            if len(ready) == len(actors):
                docker("pause", controller.container_id, timeout=10)
                cleanup.callback(docker, "unpause", controller.container_id, timeout=10)
                if "frozen 1" not in (controller.cg / "cgroup.events").read_text().splitlines():
                    raise RuntimeError("loader controller pause was not observed")
                (directory / "exit-barrier.json").write_text(json.dumps({
                    "controller": controller.container_id, "frozen_ns": time.monotonic_ns(), "ranks": ready,
                }) + "\n")
                held.close()
                released = True

        yield synchronize


def wait_cohort(audit, job, spec, timeout=150, synchronize=None):
    until = time.monotonic() + timeout
    world = spec["world_size"]
    while True:
        with audit.lock:
            actors = sorted(audit.attempts.values(), key=lambda row: row["rank"])
            if len(actors) >= world:
                if ([row["rank"] for row in actors] != list(range(world))
                        or len({row["attempt_id"] for row in actors}) != 1):
                    raise RuntimeError("ambiguous loader probe cohort")
                for actor in actors:
                    if (actor["job_id"] != job or not actor["attempt_id"]
                            or actor["job_file"] != spec or actor["world_size"] != world
                            or actor["node"] != f"worker-{actor['rank']}"
                            or actor["script"] != "/opt/idd/train/train.py"
                            or actor["script_sha256"] != audit.probe_hash):
                        raise RuntimeError("unbound loader probe execution")
                if all("end_ns" in row for row in actors):
                    return actors
        if synchronize and len(actors) == world:
            synchronize(actors)
        if time.monotonic() >= until:
            raise TimeoutError("could not observe every immutable loader probe exit")
        time.sleep(.04)


def run_probe(controller, audit, directory, probe, spec):
    path = stage_input(controller, "loader.job", json.dumps(spec, allow_nan=False))
    receipt = directory / "submit.json"
    with RankOutput(audit, directory / "pipes") as output:
        command = controller.command(TRAINCTL, "submit", path, "--json")
        receipt.write_text(json.dumps({"spec": spec, "command": command}, indent=2) + "\n")
        if command["exit_code"] != 0:
            raise RuntimeError("loader probe submission failed")
        with exit_barrier(controller, audit, output, directory) as synchronize:
            actors = wait_cohort(audit, job_identity(command), spec, synchronize=synchronize)
            captured = output.finish()
    exits, records, sources = [], [], []
    for actor in actors:
        wait = output.terminal_wait(actor)
        if wait is None:
            raise RuntimeError("native loader process exit was not observed")
        trace = output.directory / wait["trace"]
        terminal = trace.read_text().splitlines()[-1]
        if "+++ exited with " not in terminal:
            raise RuntimeError("loader probe was interrupted")
        exits.append(int(terminal.split("+++ exited with ", 1)[1].split()[0]))
        stdout = "".join(row["text"] for row in captured if row["attempt_id"] == actor["attempt_id"]
                         and row["rank"] == actor["rank"] and row["stream"] == "stdout")
        for line in stdout.splitlines():
            if line.startswith("{"):
                records.append(json.loads(line))
                sources.append(actor["rank"])
    return {"request": probe, "exit_codes": exits, "records": records, "source_ranks": sources,
            "script_sha256": audit.probe_hash, "receipt": f"{directory.name}/{receipt.name}",
            "exec_trace_ref": f"{directory.name}/audit/processes.jsonl"}


def collect_loaders(args, request, capture, root, app, network, runtime):
    probe_args = copy.copy(args)
    probe_args.canonical_workload = probe_workload(args.canonical_workload, root / "workload")
    for index, probe in enumerate(request["loader_probes"]):
        spec, = [case["job"] for case in request["cases"] if case["kind"] == "single"
                 and case["job"]["seed"] == probe["seed"] and case["job"]["world_size"] == probe["world_size"]]
        directory = args.out / f"loader-{index}"
        directory.mkdir()
        # A probe exits without training or publishing a final model. Give each
        # job fresh state so its controller's recovery policy cannot affect others.
        audit = None
        try:
            with started_nodes(probe_args, root / directory.name, app, network, runtime,
                               directory=directory) as (nodes, audit, storage):
                storage.keep_work_image = False
                ready = readiness(nodes, 0)
                capture["deployment"].setdefault("readiness", ready)
                result = run_probe(nodes["controller"], audit, directory, probe, spec)
                json.dumps(result, allow_nan=False)
        except Exception as error:
            # Missing probes still block the loader gate. Preserve independent
            # training evidence and the remaining probe requests.
            failure = {"id": directory.name, "request": probe, "error": f"{type(error).__name__}: {error}"}
            (directory / "error.json").write_text(json.dumps(failure) + "\n")
            capture.setdefault("probe_errors", []).append(failure)
        else:
            capture["loader_probes"].append(result)
        finally:
            if audit is not None:
                capture["tamper_events"].extend(audit.rejected)
    return capture
