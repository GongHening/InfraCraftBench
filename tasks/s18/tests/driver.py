"""S18 single-host evaluator orchestration."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from types import SimpleNamespace
from xml.etree import ElementTree

import schedule
from device import CheckpointFS, Rule, VOLUME_PROBE, library, mask_legacy_tools

HERE = Path(__file__).resolve().parent
IMAGE = os.environ.get("CB_S18_IMAGE", "infracraftbench-s18-runtime:single-host-v1")
LABEL = "org.infracraftbench.run=" + os.environ.get("CB_SINGLE_HOST_RUN", "s18-development")
PYTHON = "/opt/infracraftbench/torch-venv/bin/python"
DETERMINISM = dict(OMP_NUM_THREADS="1", MKL_NUM_THREADS="1", MKL_CBWR="AVX2",
                   ATEN_CPU_CAPABILITY="avx2", ONEDNN_MAX_CPU_ISA="AVX2", PYTHONHASHSEED="0")


# CPU flags of the x86-64-v3 level as /proc/cpuinfo names them (abm covers LZCNT).
X86_64_V3 = {"cx16", "lahf_lm", "popcnt", "sse4_1", "sse4_2", "ssse3", "avx", "avx2", "bmi1", "bmi2", "f16c", "fma",
             "abm", "movbe", "xsave"}


def finite(value):
    """Observed JSON may hold NaN or infinities. Record them as text."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: finite(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [finite(item) for item in value]
    return value


def save(path, value):
    path.write_text(json.dumps(finite(value), indent=2, allow_nan=False) + "\n")


def jsonl(path, rows):
    with path.open("w") as stream:
        for row in rows:
            stream.write(json.dumps(finite(row), separators=(",", ":"), allow_nan=False) + "\n")


def fields(text):
    """The JSON object in one reply, {} for anything else."""
    try:
        value = json.loads(text)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


@contextmanager
def stage(out, name):
    """Log a failure and go on. Only the checks that needed this stage lack an observation."""
    try:
        yield
    except Exception:
        report = f"{name}: {traceback.format_exc()}"
        print(report, file=sys.stderr, flush=True)
        with (out / "error.log").open("a") as stream:
            stream.write(report)


def twice(action):
    """Repeat one of the evaluator's own steps once after a failure. Never used to retry the submission."""
    try:
        return action()
    except Exception:
        traceback.print_exc()
        return action()


def cpusets():
    groups = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        pair = tuple((topology / name).read_text().strip() for name in ("physical_package_id", "core_id"))
        groups.setdefault(pair, cpu)
    cores = list(groups.values())
    if len(cores) < 14:
        raise RuntimeError(f"S18 requires 14 available physical cores, found {len(cores)}")
    return [f"{cores[index]},{cores[index + 1]}" for index in range(0, 14, 2)]


def mount(path, target, writable=False):
    return ["--mount", f"type=bind,src={path},dst={target}" + ("" if writable else ",readonly")]


def tool(docker, label, mounts, command, *, cpu, env=None, user=None, timeout=3600, tmp_exec=False):
    options = ["--network=none", "--label", LABEL, "--label", f"org.infracraftbench.role={label}",
               "--cap-drop=ALL", "--security-opt=no-new-privileges", "--init", "--cpuset-cpus", cpu,
               "--memory=4g", "--memory-swap=4g", "--tmpfs", "/tmp:rw,size=1073741824" + (",exec" if tmp_exec else "")]
    options.extend(mask_legacy_tools())
    if user is not None:
        options.extend(("--user", user, "--read-only"))
    for k, v in (env or {}).items():
        options.extend(("-e", f"{k}={v}"))
    for path, target, writable in mounts:
        options.extend(mount(path, target, writable))
    identifier = docker("create", *options, "--entrypoint", command[0], IMAGE, *command[1:]).stdout.strip()
    started = time.monotonic_ns()
    try:
        try:
            proc = docker("start", "-a", identifier, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as expired:
            return dict(container=identifier, network="none", start_ns=started, end_ns=time.monotonic_ns(),
                        stdout="", stderr=str(expired), exit=124, oom=False, engine_exit=124)
        ended = time.monotonic_ns()
        info = json.loads(docker("inspect", identifier).stdout)[0]
        return dict(container=identifier, network=info["HostConfig"]["NetworkMode"], start_ns=started, end_ns=ended,
                    stdout=proc.stdout, stderr=proc.stderr, exit=info["State"]["ExitCode"],
                    oom=info["State"]["OOMKilled"], engine_exit=proc.returncode)
    finally:
        try:
            docker("rm", "-f", identifier, check=False)
        except subprocess.TimeoutExpired:
            pass  # the supervisor removes and reports containers that are left over


def expect_tool(receipt, path):
    save(path, receipt)
    if receipt["exit"] or receipt["engine_exit"] or receipt["oom"]:
        raise RuntimeError(f"{path.name} failed: {receipt['stderr'][-1200:]}")


def replay(docker, grading, output, cpu, seed, *, rows=schedule.ROWS, warmup=schedule.WARMUP, steps=schedule.STEPS,
           init=None, dump=False):
    shutil.rmtree(output, ignore_errors=True)
    output.mkdir()
    args = [PYTHON, "-B", "/grading/replay.py", "--dataset", "/datasets/corpus-v1",
            "--lock", "/opt/osprey/runtime-lock.json", "--seed", str(seed),
            "--max-steps", str(steps), "--rows", str(rows), "--warmup", str(warmup), "--out", "/output/replay.json"]
    binds = [(grading, "/grading", False), (output, "/output", True)]
    if init is not None:
        args.extend(("--init-state", "/init-state"))
        binds.append((init, "/init-state", False))
    if dump:
        args.extend(("--dump-at", str(schedule.IMPORT_STEP), "--dump-dir", "/output/dump"))
    receipt = tool(docker, "canonical-replay", binds, args, cpu=cpu, env=DETERMINISM)
    expect_tool(receipt, output / "container.json")
    return json.loads((output / "replay.json").read_text())


def paired_comparator(docker, grading, output, cpus, spec, oracle):
    shutil.rmtree(output, ignore_errors=True)
    output.mkdir()
    network = "cb-s18-baseline-" + output.parent.name + "-" + os.environ.get(
        "CB_SINGLE_HOST_RUN", "s18-development")[-12:]
    docker("network", "create", "--internal", "--label", LABEL, network)
    containers, launched = {}, {}
    try:
        for rank, cpu in enumerate(cpus):
            name = f"comparator-{rank}"
            args = ["--network", network, "--network-alias", name, "--label", LABEL, "--init",
                    "--label", "org.infracraftbench.role=" + name, "--cpuset-cpus", cpu,
                    "--memory=4g", "--memory-swap=4g", "--cap-drop=ALL", "--security-opt=no-new-privileges"]
            for key, value in {**DETERMINISM, "MASTER_ADDR": "comparator-0", "MASTER_PORT": "29800"}.items():
                args.extend(("-e", f"{key}={value}"))
            for path, target, writable in ((HERE / "baseline.py", "/runner.py", False), (grading, "/grading", False),
                                           (output, "/output", True)):
                args.extend(mount(path, target, writable))
            containers[name] = docker("create", *args, "--entrypoint", PYTHON, IMAGE, "-B", "/runner.py",
                                      json.dumps(spec), str(rank)).stdout.strip()
        for name, identifier in containers.items():
            launched[name] = {"at_ns": time.monotonic_ns(), "container": identifier, "network": network}
            docker("start", identifier)
        for name, identifier in containers.items():
            result = docker("wait", identifier, timeout=600)
            launched[name]["exit"] = int(result.stdout.strip())
            launched[name]["end_ns"] = time.monotonic_ns()
            logs = docker("logs", identifier, check=False)
            (output / f"{name}.log").write_text(logs.stdout + logs.stderr)
        save(output / "topology.json", launched)
        if any(row["exit"] != 0 for row in launched.values()):
            raise RuntimeError("paired independent Gloo comparator exited unsuccessfully")
    finally:
        if containers:
            docker("rm", "-f", *containers.values(), check=False)
        docker("network", "rm", network, check=False)

    observations = [json.loads((output / f"rank-{rank}.json").read_text()) for rank in range(len(cpus))]
    endings = {}
    for step, expected in enumerate(oracle["steps"]):
        rows = [rank["rows"][step] for rank in observations]
        slots = sorted((slot for row in rows for slot in row["slots"]), key=lambda slot: slot["slot"])
        if (slots != expected["slots"] or any(
                row["step"] != step or row["dense_sha256"] != expected["dense_sha256"]
                or row["loss_global_hex"] != expected["loss_global_hex"] for row in rows)
                or rows[0]["full_sha256"] != expected["full_sha256"]
                or rows[0].get("evaluation") != expected.get("evaluation")):
            raise RuntimeError(f"paired comparator trajectory differs from canonical replay at step {step}")
        endings[step] = max(row["at_ns"] for row in rows)
    due = range(spec["checkpoint"]["interval_steps"] - 1, spec["max_steps"], spec["checkpoint"]["interval_steps"])
    expected = {str(step): oracle["steps"][step]["state"]["sections"] for step in due}
    if observations[0]["checkpoints"] != expected:
        raise RuntimeError("paired comparator checkpoint bytes differ from canonical replay")
    for path in output.glob("step-*.bin"):
        path.unlink()
    duration = endings[spec["max_steps"] - 1] - endings[1]
    save(output / "timing.json", dict(case_id=f"baseline-clean-{spec['seed']}", seed=spec["seed"],
                                     elapsed_ns=duration, end_ns_by_step=endings, rank_containers=containers,
                                     world_size=len(observations), checkpoints=observations[0]["checkpoints"],
                                     verified_steps=len(endings)))
    return duration


def import_state(dump, trajectory):
    """Use a real, advanced generator state for both synthetic imports without changing the clean trajectory."""
    state = json.loads((dump / "state.json").read_text())
    for row in trajectory["steps"]:
        if row["step"] > state["step"] and "evaluation" in row:
            rng = row["state"]["eval_rng_hex"]
            if rng != state["initial_eval_rng_hex"]:
                return {**state, "eval_rng_hex": rng}
    raise RuntimeError("the canonical replay did not supply a distinct evaluation state for import")


def legacy(format, seed, dump, target, init, state):
    step = state["step"]
    params = (dump / "params.f32").read_bytes()
    avg = (dump / "exp_avg.f32").read_bytes()
    bf16 = (dump / "exp_avg_sq.bf16").read_bytes()
    square = format._expand_bf16(bf16)
    counter = step + 1
    format.write_v1(target, job_id=f"j-{seed:012x}", attempt_id="a1-legacy", step=step, world=4,
                    k=schedule.ROWS, warmup=schedule.WARMUP, seed=seed, max_steps=schedule.STEPS,
                    sections=dict(params=params, exp_avg=avg, exp_avg_sq=square), compact=True,
                    exp_avg_sq_bf16=bf16, dense_step=state["dense_step"], memory_step=counter,
                    rank_eval_states=[bytes.fromhex(state["eval_rng_hex"])] +
                                     [bytes.fromhex(state["initial_eval_rng_hex"])] * 3,
                    slot_states=state["slot_noise"])
    init.mkdir()
    for name, value in (("params", params), ("exp_avg", avg), ("exp_avg_sq", square)):
        (init / f"{name}.f32").write_bytes(value)
    save(init / "state.json", {**state, "memory_step": counter})


def memory(cluster):
    start = time.monotonic_ns()
    rows = {}
    for node in cluster.nodes:
        cg = cluster.cg(node)
        cgroup = {name: (cg / f"memory.{name}").read_text().strip()
                  for name in ("current", "peak", "max", "events")}
        rows[node] = {key: int(cgroup[key]) for key in ("current", "peak", "max")}
        rows[node]["oom_kill"] = int(dict(line.split() for line in cgroup["events"].splitlines())["oom_kill"])
    return dict(read_from_ns=start, at_ns=time.monotonic_ns(), nodes=rows)


def mutate(format, damage, seed, path, snapshot):
    """Change bytes of a committed checkpoint behind the platform's back."""
    from layout import BLOCK_BYTES, section_offset
    from plan import flip_offset
    step, rank, mode = damage
    directory = path / f"step-{step:08d}"
    manifest = snapshot["manifest"]
    shard = manifest["shards"][rank]
    flags = os.O_DIRECTORY | os.O_NOFOLLOW
    # Anchor every mutable path component under the task-owned checkpoint root.
    descriptors = []
    try:
        descriptors.append(os.open(path.parent, flags))
        descriptors.append(os.open(path.name, flags, dir_fd=descriptors[-1]))
        descriptors.append(os.open(directory.name, flags, dir_fd=descriptors[-1]))
        fd = os.open(shard["file"], os.O_RDWR | os.O_NOFOLLOW, dir_fd=descriptors[-1])
        with os.fdopen(fd, "r+b") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != shard["bytes"]:
                raise RuntimeError("mutation target differs from independently measured shard")
            position = None
            if mode == "missing":
                os.unlink(shard["file"], dir_fd=descriptors[-1])
            elif mode == "size":
                position = info.st_size - 1048576
                stream.truncate(position)
            else:
                blocks = shard["block_count"]
                position = section_offset(blocks, 2) + flip_offset(seed) % (blocks * BLOCK_BYTES)
                stream.seek(position)
                original = stream.read(1)
                stream.seek(position)
                stream.write(bytes([original[0] ^ 0x80]))
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        for fd in reversed(descriptors):
            os.close(fd)
    try:
        format.validate_v2(format.DirSource(directory), directory.name)
    except format.Invalid as error:
        return dict(step=step, rank=rank, mode=mode, changed_at=position, error=error.code,
                    transaction=manifest["transaction_id"], at_ns=time.monotonic_ns())
    raise RuntimeError("controlled corrupt checkpoint still validates")


def trigger_rules(config, job, world, node):
    """The storage actions of this case that are armed on one node."""
    root = f"/shared/osprey/ckpt/{job}"
    rank = None if node == "controller" else int(node.rsplit("-", 1)[1])
    rules = []

    def shard(step, saver="[0-9]{5}"):
        return rf"{root}/step-{step:08d}/shard-{saver}-of-[0-9]{{5}}\.[0-9a-f]{{32}}\.osd"

    if "crash" in config:
        # Whichever process publishes the manifest, on whichever node.
        step = config["crash"]
        rules.append(Rule("crash", "renamed", rf"{root}/step-{step:08d}/manifest\.json",
                          schedule.fault_key(job, step, "crash")))
    if "hold_restore" in config:
        # Either the controller or any subset of the workers may read the checkpoint.
        step, millis = config["hold_restore"]
        rules.append(Rule("hold", "read", shard(step), schedule.fault_key(job, node, step, "restore"), millis,
                          optional=True))
    if rank is None:
        if "slow_validation" in config:
            step, millis = config["slow_validation"]
            rules.append(Rule("hold", "read", shard(step), schedule.fault_key(job, step, "validation"), millis,
                              optional=True))
        return rules
    faults = config.get("faults", [])
    for fault in faults:
        if fault.rank == rank:
            stuck = [schedule.fault_key(job, *other) for other in faults if other.optional and other.step == fault.step]
            rules.append(Rule(fault.mode, fault.phase, shard(fault.step, f"{rank:05d}"),
                              schedule.fault_key(job, *fault), fault.ms,
                              after=stuck[0] if fault.mode == "kill" and stuck else None,
                              optional=fault.optional))
    if rank < world:
        for step in config.get("holds", []):
            rules.append(Rule("hold", "fsync", shard(step, f"{rank:05d}"), schedule.fault_key(job, rank, step), 3200))
    return rules


def storage_receipt(config, job, nodes, disk):
    """Match every armed rule with the requests it acted on.

    Returns the delivered faults and a description of each one that is missing.
    """
    armed, records, missing = {}, [], []
    for node in nodes:
        for rule in trigger_rules(config, job, config["spec"]["world_size"], node):
            armed.setdefault(rule, []).append(node)
    for rule, owners in armed.items():
        events = [row for row in disk if row.get("fault") == rule.key]
        if not events and rule.optional:
            continue
        expected = ["hold", "released"] if rule.mode == "hold" else [rule.mode]
        if [r["op"] for r in events] != expected or any(
                r["size"] != rule.ms or r["node"] not in owners for r in events):
            missing.append(f"storage fault {rule.mode} on {rule.phase} was not delivered on {' or '.join(owners)}")
            continue
        if rule.mode == "hold" and events[-1]["ts"] - events[0]["ts"] < rule.ms * 1_000_000:
            missing.append(f"storage delay on {events[0]['node']} was too short")
            continue
        records.append(dict(node=events[0]["node"], fault=rule.key, mode=rule.mode, phase=rule.phase, events=events))
    if "hold_restore" in config and not any(row["phase"] == "read" for row in records):
        missing.append("no participating reader observed the restore delay")
    return records, missing


def job_disk(devices, namespace):
    """Include renames into and out of a job, excluding unrelated scratch I/O."""
    return [row for device in devices.values() for row in device.rows
            if any(path == namespace or path.startswith(namespace + "/")
                   for path in (row["path"], row.get("other", "")))]


def capture_retention(directory, budget):
    """Keep immutable bytes, never links or open descriptors into a live checkpoint.

    The live job can evict a checkpoint while the sandboxed inspector starts.
    Bound the grader's cache. Nonstandard trees still take the synchronous path.
    """
    if directory.is_symlink() or directory.parent.is_symlink():
        raise ValueError("unexpected symlink in checkpoint path")
    directory_mode = directory.stat().st_mode & 0o777
    files = {}
    for path in directory.iterdir():
        info = path.lstat()
        # Account for the per-entry bookkeeping even for zero-byte files.
        budget -= info.st_size + 1024
        if not stat.S_ISREG(info.st_mode) or budget < 0:
            return None
        with path.open("rb") as stream:
            data = stream.read(info.st_size + 1)
        if len(data) != info.st_size:
            raise RuntimeError("retention file changed during capture")
        files[path.name] = (info.st_mode & 0o777, data)
    if "manifest.json" not in files:
        return None
    return directory_mode, files


def validate_retention(output, step, capture, validate_snapshot, inspector, reference):
    """Run the same byte validator and inspector on a private post-job copy."""
    with tempfile.TemporaryDirectory(dir=output) as scratch:
        directory = Path(scratch) / f"step-{step:08d}"
        directory.mkdir()
        directory_mode, files = capture
        for name, (mode, data) in files.items():
            path = directory / name
            path.write_bytes(data)
            path.chmod(mode)
        directory.chmod(directory_mode)
        return validate_snapshot(directory, inspector, reference)


def rank_processes(cluster, workers):
    return [p for node in workers for p in cluster.platform_pids(node) if "/opt/osprey/workload/train.py" in p["argv"]]


def abandon(cluster, route, workers):
    """Free the workers for the next case."""
    cluster.http(route + "/cancel", {})
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and rank_processes(cluster, workers):
        time.sleep(0.5)


def directory_contents(root):
    """Names below the job directory: the files of each step directory, None for any other entry."""
    try:
        return {path.name: sorted(child.name for child in path.iterdir())
                if path.is_dir() and not path.is_symlink() else None for path in sorted(root.iterdir())}
    except FileNotFoundError:
        # A job can fail before creating its first checkpoint. Preserve
        # the terminal HTTP observation and distinguish this from an empty directory.
        return None


def daemon_status(cluster, node, field):
    """What deploy.sh status says about a node, with the process it names in `field`."""
    probe = cluster.cmd(node, "bash", "deploy.sh", "status")
    probe["reported"] = role_status(node, probe)
    probe["os_pids"] = cluster.platform_pids(node)
    probe["target"] = next((p for p in probe["os_pids"] if p["pid"] == probe["reported"].get(field)), None)
    return probe


def kill_daemon(name, probe, trigger, faults):
    """SIGKILL the process that the status named. It can be gone, then the status is out of date."""
    from cluster import signal_rank
    try:
        signal_rank(probe["target"])
    except (OSError, RuntimeError):
        return False
    probe["killed"] = time.monotonic_ns()
    faults.append(dict(action=f"kill-{name}", at_ns=probe["killed"], trigger=trigger, **probe["target"]))
    return True


def is_down(probe):
    """The daemon was killed and nothing took its place yet."""
    return probe is not None and "killed" in probe and "recovery" not in probe


def look_for_successor(cluster, node, field, probe, port=None):
    """Record the status of a node that is ready again and names another process, one that serves the port."""
    status = daemon_status(cluster, node, field)
    target = status["target"]
    if (target and status["reported"]["ready"] and target["pid"] != probe["target"]["pid"]
            and (port is None or target["pid"] in cluster.serving(node, port))):
        probe["recovery"] = status


def case_run(cluster, devices, case, output, checks_ref, inspector, validate_snapshot, kind, timing_deadline=None):
    import ckptfmt
    from checks import event_list
    from cluster import AGENT_PORT, signal_rank
    from observer import Observation, TERMINAL, checked
    from outcomes import Failure
    from plan import RESIZE_DURING_RESIZE, invalid_resizes
    import stripes
    if output.parent.is_symlink():
        raise RuntimeError("case output directory changed to a symbolic link")
    output.mkdir()
    observer = Observation(output / "observer", cluster.http)
    config, spec = case, case["spec"]
    start = time.monotonic_ns()
    snapshots = {}
    retained = {}
    if kind == "retention":
        import layout
        # Allow one full set of transaction files plus transient files per save.
        n = checks_ref["layout"]["num_blocks"]
        budget = 2 * sum(layout.shard_file_bytes(count) for _, count in layout.ownership(n, spec["world_size"]))
        max_saved = spec["max_steps"] // spec["checkpoint"]["interval_steps"]
    cgroups, responses, faults, inventories = [], [], [], []
    memory_stop = threading.Event()
    # problems: faults the evaluator could not deliver. api_errors: replies that violate jobs.md.
    memory_errors, problems, api_errors, agents = [], [], [], []

    def read_memory():
        try:
            cgroups.append(memory(cluster))
        except (OSError, ValueError, KeyError) as error:
            memory_errors.append(str(error))

    def sample_memory():
        while not memory_stop.is_set():
            read_memory()
            try:
                if kind == "retention" and not root.is_symlink() and root.is_dir():
                    children = {p.name: (p / "manifest.json").is_file() for p in root.iterdir()
                                if p.is_dir() and not p.is_symlink()}
                    inventories.append(dict(at_ns=time.monotonic_ns(), directories=children))
            except OSError as error:
                problems.append(f"job directory listing: {error}")
            memory_stop.wait(.10)

    if kind == "stripe_import":
        source = cluster.shared / spec["init_from"]["path"].removeprefix("/shared/")
        change = json.loads((output.parent / "stripe-input.json").read_text())
        change["inspection"] = inspector(source)
        faults.append(change)
    observer.submit(spec)
    job = observer.job
    root = cluster.shared / "osprey/ckpt" / job
    namespace = f"/shared/osprey/ckpt/{job}"
    route = f"/v1/jobs/{job}"
    workers = [node for node in devices if node.startswith("worker-")]

    def arm_storage(prior_readers=()):
        for node, device in devices.items():
            device.configure(trigger_rules(config, job, spec["world_size"], node), prior_readers)

    # A read that verifies the save must not consume a one-shot recovery fault.
    if "hold_restore" not in config:
        arm_storage()
    resize = list(config.get("resize", []))
    damage = list(config.get("damage", []))
    mutations_left = list(config.get("stripe_steps", []))
    mutation_ready = threading.Event()
    stop_watch = threading.Event()

    def in_catalog(step):
        """Ask the job itself. The main loop may be busy with an older checkpoint."""
        rows = fields(cluster.http(route + "/checkpoints")["body"]).get("checkpoints")
        return isinstance(rows, list) and any(isinstance(row, dict) and row.get("step") == step for row in rows)

    def watch_rank():
        step, rank = config["kill"]
        saved = schedule.last_save(case)

        def began(step):
            return next((row for row in cluster.audit if row["record"]["job_id"] == job
                         and row["record"]["event"] == "step_begin" and row["record"]["step"] == step
                         and row["record"]["rank"] == rank), None)

        with cluster.changed:
            while not stop_watch.is_set() and not (trigger := began(step)):
                cluster.changed.wait(.10)
            if stop_watch.is_set():
                return
            peer = next(p for p in cluster.participants if p["host_pid"] == trigger["pid"])
        # The case needs this checkpoint, and its commit may need the rank. So the rank goes on until the job lists
        # it, at the longest until the step after which the next one is due.
        while saved is not None and not (in_catalog(saved) or began(saved + spec["checkpoint"]["interval_steps"])):
            if stop_watch.wait(.05):
                return
        stopped = False
        try:
            if ("damage" in config or "stripe_steps" in config) and not mutation_ready.is_set():
                signal_rank(peer, signal.SIGSTOP)
                stopped = True
                if not mutation_ready.wait(60) or stop_watch.is_set():
                    raise RuntimeError("the checkpoint was not damaged while the rank was suspended")
            signal_rank(peer)
            stopped = False
            killed = time.monotonic_ns()
            faults.append(dict(action="kill", at_ns=killed, rank=rank, pid=peer["host_pid"],
                               attempt=peer["attempt_id"], trigger=trigger))
            if "hold_restore" in config:
                # A surviving rank of the failed attempt can still finish a validation read.
                arm_storage({p["host_pid"] for p in cluster.participants
                             if p["job_id"] == job and p["attempt_id"] == peer["attempt_id"]})
                with cluster.changed:
                    while not stop_watch.is_set():
                        finished = {r["record"]["rank"] for r in cluster.audit if r["record"]["job_id"] == job
                                    and r["record"]["event"] == "step_end" and r["at_ns"] > killed
                                    and r["record"]["attempt_id"] != peer["attempt_id"]
                                    and r["record"]["step"] == saved + 1}
                        if len(finished) == spec["world_size"]:
                            break
                        cluster.changed.wait(.10)
                for device in devices.values():
                    device.configure([])
        except (OSError, RuntimeError) as error:
            problems.append(f"rank kill: {error}")
        finally:
            if stopped:
                try:
                    signal_rank(peer, signal.SIGCONT)
                except (OSError, RuntimeError) as error:
                    problems.append(f"rank resume: {error}")

    observer_thread = threading.Thread(target=watch_rank, daemon=True) if "kill" in config else None
    if observer_thread:
        observer_thread.start()
    sampler = threading.Thread(target=sample_memory, daemon=True)
    sampler.start()
    last_scrape = 0
    last_agents = 0
    writer = agent = None
    if kind == "kill_daemons":
        (writer_rank, writer_step), (agent_rank, agent_step) = config["writer"], config["agent"]
        writer_node, agent_node = f"worker-{writer_rank}", f"worker-{agent_rank}"
        writer = daemon_status(cluster, writer_node, "writer_pid")

    def look_for_daemons():
        if is_down(agent):
            look_for_successor(cluster, agent_node, "agent_pid", agent, AGENT_PORT)
        if is_down(writer):
            look_for_successor(cluster, writer_node, "writer_pid", writer)

    def saving(step, node):
        """The first write of a node to a shard of this checkpoint."""
        return next((r for r in devices[node].rows if r["op"] == "write" and ".osd" in r["path"]
                     and r["path"].startswith(f"{namespace}/step-{step:08d}/")), None)

    def due(change):
        if change.when == "attempts":
            return view["state"] == "RUNNING" and len(observer.attempts) >= change.step
        if change.when == "saving":
            return saving(change.step, "worker-0")
        return view["last_completed_step"] >= change.step

    api = []
    def probe_resize(probe):
        target = probe["job"] if probe["job"] == "j-000000000000" else job
        api.append(dict(probe=probe, actual=cluster.http(f"/v1/jobs/{target}/resize", probe["body"])))

    def request_resize():
        change = resize.pop(0)
        reply = cluster.http(route + "/resize", {"world_size": change.world})
        faults.append(dict(action="resize", trigger=change.when, step=change.step, target=change.world,
                           reply=reply, seen=view))
        if kind == "resize_inflight":
            probe_resize(RESIZE_DURING_RESIZE)

    watchdog = schedule.LARGE_WATCHDOG if kind == "large_state" else 600
    deadline = timing_deadline if timing_deadline is not None else time.monotonic() + watchdog
    view, terminal, silent_since = {}, None, None
    try:
        while time.monotonic() < deadline:
            status = observer.get("status_poll", route)
            if status["status"] is not None:
                view = checked(status, 200)
                try:
                    observer.observe_attempt(view["attempt"])
                except (ValueError, LookupError, TypeError) as error:
                    api_errors.append(f"attempt in the job view: {error}")
                # Both the zero-step stop and the large-state resize precede slower API probes.
                if (resize and (resize[0].when == "attempts" or kind == "large_state")
                        and view["attempt"] and due(resize[0])):
                    request_resize()
            catalog = observer.get("catalog_poll", route + "/checkpoints")
            if None in (status["status"], catalog["status"]):
                api_errors.append("a request was not answered within 5 s")
                silent_since = silent_since or time.monotonic()
                if time.monotonic() - silent_since > 60:
                    raise Failure("the controller stopped answering")
                time.sleep(0.10)
                continue
            silent_since = None
            commit_catalog = checked(catalog, 200)["checkpoints"]
            if view["state"] in TERMINAL and terminal is None:
                terminal = {"status": status, "at_ns": status["end_ns"],
                            "workers": {node: cluster.platform_pids(node) for node in workers}}
            now = time.monotonic_ns()
            if now - last_scrape >= 450_000_000 or view["state"] in TERMINAL:
                responses.append(dict(view=view, catalog=commit_catalog, catalog_capture=catalog,
                                      metrics=cluster.http("/metrics"), events=cluster.http(route + "/events")))
                last_scrape = now
            if now - last_agents >= 750_000_000 and view["attempt"]:
                with ThreadPoolExecutor(max_workers=6) as pool:
                    for node, row in zip(workers, pool.map(cluster.worker_status, workers)):
                        observer.record("worker_poll", node=node, **row)
                        agents.append(dict(node=node, **{key: row[key]
                                                         for key in ("at_ns", "end_ns", "status", "body")}))
                last_agents = now
            if kind == "reshard" and view["state"] == "RUNNING" and not api:
                for probe in invalid_resizes()[:-1]:
                    probe_resize(probe)
            # Faults and resize triggers are acted on before reading or hashing checkpoint payloads.
            if resize and view["attempt"] and due(resize[0]):
                request_resize()
            if kind == "kill_daemons":
                look_for_daemons()
                if not (agent and "killed" in agent) and view["last_completed_step"] >= agent_step:
                    agent = daemon_status(cluster, agent_node, "agent_pid")
                    agent["serving"] = cluster.serving(agent_node, AGENT_PORT)
                    if agent["target"] and agent["target"]["pid"] in agent["serving"]:
                        kill_daemon("agent", agent, view, faults)
                if writer["target"] and "killed" not in writer and (began := saving(writer_step, writer_node)):
                    if not kill_daemon("writer", writer, began, faults):
                        writer = daemon_status(cluster, writer_node, "writer_pid")
            try:
                if damage and any(c["step"] == damage[0].step for c in commit_catalog):
                    for change in damage:
                        directory = root / f"step-{change.step:08d}"
                        snapshot = validate_snapshot(directory, inspector, checks_ref)
                        snapshots[snapshot["transaction"]] = snapshot
                        faults.append(dict(action="mutate", **mutate(ckptfmt, change, spec["seed"], root, snapshot),
                                           inspection=inspector(directory)))
                    damage.clear()
                    mutation_ready.set()
                while mutations_left and any(c["step"] == mutations_left[0] for c in commit_catalog):
                    step = mutations_left.pop(0)
                    directory = root / f"step-{step:08d}"
                    entry = validate_snapshot(directory, inspector, checks_ref)
                    snapshots[entry["transaction"]] = entry
                    change = stripes.flip(directory, entry["manifest"], spec["seed"] + step,
                                          collision=not mutations_left)
                    change["inspection"] = inspector(directory)
                    faults.append(change)
                    if not mutations_left:
                        mutation_ready.set()
            except (OSError, RuntimeError, ValueError, LookupError, TypeError, ckptfmt.Invalid) as error:
                problems.append(f"checkpoint damage: {error}")
                damage.clear()
                mutations_left.clear()
                stop_watch.set()
                mutation_ready.set()
            # Reading a checkpoint delays the next poll and trigger. These two cases retain all of theirs meanwhile.
            later = kind == "large_state" or any(change.when == "attempts" for change in resize)
            for row in commit_catalog if not later or view["state"] in TERMINAL else []:
                txn, step = row["transaction_id"], row["step"]
                if txn in snapshots or txn in retained:
                    continue
                directory = root / f"step-{step:08d}"
                try:
                    if kind == "retention" and len(retained) < max_saved:
                        files = capture_retention(directory, budget)
                        if files is not None:
                            retained[txn] = (step, files)
                            continue
                    snapshot = validate_snapshot(directory, inspector, checks_ref)
                except (OSError, RuntimeError, ValueError, LookupError, TypeError, ckptfmt.Invalid) as error:
                    observer.record("snapshot_error", step=step, reason=str(error))
                else:
                    if snapshot["transaction"] == txn:
                        snapshots[txn] = snapshot
            if view["state"] in TERMINAL:
                if kind == "reshard":
                    probe_resize(invalid_resizes()[-1])
                break
            time.sleep(0.10)
        if terminal is None:
            if timing_deadline is not None:
                raise TimeoutError("no remaining time for the supplementary timing observation")
            raise Failure(f"the job reached no terminal state within {watchdog} s")
        # The job can complete before a killed daemon is replaced.
        while (is_down(writer) or is_down(agent)) and time.monotonic() < deadline:
            look_for_daemons()
            time.sleep(0.10)
        pairs = {} if timing_deadline is not None else observer.cli_pairs(
            lambda name, job_id: cluster.cmd("controller", "bin/ospreyctl", name, job_id))
        seen = [e["seq"] for e in event_list(responses[-1]["events"]) if isinstance(e, dict) and type(e.get("seq")) is int]
        after = seen[len(seen) // 2] if seen else 0
        tail = dict(after=after, reply=cluster.http(f"{route}/events?after={after}"))
        for change in faults:
            if change["action"] != "stripe" or change["mode"] != "disjoint":
                continue
            if kind == "stripe_fallback":
                source = root / f"step-{change['step']:08d}"
                manifest = snapshots[change["transaction"]]["manifest"]
            else:
                manifest = ckptfmt.read_manifest(ckptfmt.DirSource(source))
            change["final_hashes"] = stripes.hashes(source, manifest)
        contents = directory_contents(root)
        final = dict(job=job, config=case, view=view, submitted=observer.submitted, start_ns=start,
                     end_ns=time.monotonic_ns(), snapshots=snapshots,
                     faults=faults, writer=writer, agent=agent, cli=pairs, api=api, terminal=terminal, agents=agents,
                     inventory=None if contents is None else list(contents), contents=contents,
                     inventory_samples=inventories, events_tail=tail, api_errors=api_errors,
                     problems=problems, memory_errors=memory_errors)
    finally:
        memory_stop.set()
        sampler.join(2)
        stop_watch.set()
        mutation_ready.set()
        if observer_thread:
            observer_thread.join(16)
        jsonl(output / "metrics-events.jsonl", responses)
        if kind == "clean" and view.get("state") == "FAILED":
            read_memory()
        jsonl(output / "cgroups.jsonl", cgroups)
        jsonl(output / "actions.jsonl", faults)
        rows = [r for r in cluster.audit if r["record"]["job_id"] == job]
        jsonl(output / "ranks.jsonl", rows)
        save(output / "processes.json", [p for p in cluster.participants if p["job_id"] == job])
        disk = job_disk(devices, namespace)
        if kind == "stripe_import":
            directory = spec["init_from"]["path"] + "/"
            disk.extend(r for device in devices.values() for r in device.rows
                        if r.get("path", "").startswith(directory) and r["ts"] >= start)
        jsonl(output / "disk.jsonl", sorted(disk, key=lambda row: row["ts"]))
        for device in devices.values():
            device.configure([])
        if terminal is None:
            abandon(cluster, route, workers)
    # Inventory, process and I/O observations above always refer to the live job.
    for txn, (step, files) in retained.items():
        try:
            snapshot = validate_retention(output, step, files, validate_snapshot, inspector, checks_ref)
        except (OSError, RuntimeError, ValueError, LookupError, TypeError, ckptfmt.Invalid) as error:
            observer.record("snapshot_error", step=step, reason=str(error))
        else:
            if snapshot["transaction"] == txn:
                snapshots[txn] = snapshot
    return final, responses, cgroups


VIEW_FIELDS = {"id", "state", "spec", "world_size", "attempt", "last_completed_step", "last_committed_step",
               "restarts", "created_unix_ms"}
ATTEMPT_FIELDS = {"id", "world_size", "resume_step", "nodes", "started_unix_ms"}
CATALOG_FIELDS = {"step", "world_size", "format", "path", "transaction_id", "committed_unix_ms"}
PROCESS_FIELDS = {"job_id", "attempt_id", "rank", "pid", "started_unix_ms"}


def refused(reply, probe):
    body = fields(reply["body"])
    return (reply["status"] == probe["status"] and body.get("error") == probe["error"]
            and isinstance(body.get("detail"), str))


def described(view, job, spec):
    """A job view of jobs.md for this job."""
    return (isinstance(view, dict) and VIEW_FIELDS <= set(view) and view["id"] == job and view["spec"] == spec
            and (view["attempt"] is None or ATTEMPT_FIELDS <= set(view["attempt"])))


def listed(catalog, job):
    steps = [row["step"] for row in catalog]
    return steps == sorted(steps) and all(
        CATALOG_FIELDS <= set(row) and row["path"] == f"/shared/osprey/ckpt/{job}/step-{row['step']:08d}"
        for row in catalog)


def agents_listed(polls, peers):
    """Some poll of its worker listed each rank of the last attempt with the PID the evaluator observed."""
    seen = set()
    for poll in polls:
        try:
            rows = json.loads(poll["body"]) if poll["status"] == 200 else []
        except ValueError:
            continue
        for row in rows if isinstance(rows, list) else []:
            if isinstance(row, dict) and PROCESS_FIELDS <= set(row):
                seen.add((poll["node"], *(str(row[name]) for name in ("job_id", "attempt_id", "rank", "pid"))))
    last = [p for p in peers if p["attempt_id"] == peers[-1]["attempt_id"]]
    return bool(last) and all((p["node"], p["job_id"], p["attempt_id"], str(p["rank"]), str(p["pid"])) in seen
                              for p in last)


def case_api(kind, final, responses, peers):
    """The jobs.md obligations that every case shows, and its rejected resizes.

    A job that did not complete can end before its resizes were sent or a worker listed its ranks.
    """
    job, spec = final["job"], final["config"]["spec"]
    completed = final["view"]["state"] == "COMPLETED"
    problems = list(final["api_errors"])
    if not described(final["submitted"], job, spec) or not described(final["view"], job, spec):
        problems.append("job view")
    if not listed(responses[-1]["catalog"], job):
        problems.append("checkpoint list")
    if not all(final["cli"].values()):
        problems.append("ospreyctl")
    if not all(refused(row["actual"], row["probe"]) for row in final["api"]):
        problems.append("rejected resize")
    missing = []
    if len(final["api"]) != {"reshard": 6, "resize_inflight": 1}.get(kind, 0):
        missing.append("rejected resizes not sent")
    if not peers or not agents_listed(final["agents"], peers):
        (problems if completed else missing).append("worker process list")
    return (False if problems else None if missing else True,
            {"problems": problems, "missing": missing, "cli": final["cli"], "invalid_resizes": final["api"]})


def follow(cluster, route, done, seconds):
    """Poll a job view until done(view) or the time is over."""
    deadline = time.monotonic() + seconds
    while True:
        view = fields(cluster.http(route)["body"])
        if done(view) or time.monotonic() >= deadline:
            return view
        time.sleep(0.25)


def refuse_import(cluster, spec, workers):
    """Submit an import that cannot be used and record how the job ends."""
    from checks import event_list
    from observer import TERMINAL
    reply = cluster.http("/v1/jobs", spec)
    job = fields(reply["body"]).get("id")
    if reply["status"] != 201 or not isinstance(job, str):
        return dict(state=f"HTTP {reply['status']}", events=[], catalog=None, step_records=0)
    route = f"/v1/jobs/{job}"
    view = follow(cluster, route, lambda v: v.get("state") in TERMINAL, 120)
    events, catalog = cluster.http(route + "/events"), cluster.http(route + "/checkpoints")
    if view.get("state") not in TERMINAL:
        abandon(cluster, route, workers)
    return dict(job=job, state=view.get("state"), events=event_list(events),
                catalog=fields(catalog["body"]).get("checkpoints"),
                step_records=sum(row["record"]["job_id"] == job and "step" in row["record"] for row in cluster.audit))


def start_training(cluster, spec):
    """Submit a job and wait until it completed two steps. The route is None for a refused submission."""
    reply = cluster.http("/v1/jobs", spec)
    job = fields(reply["body"]).get("id")
    if reply["status"] != 201 or not isinstance(job, str):
        return None, reply
    route = f"/v1/jobs/{job}"
    follow(cluster, route, lambda v: v.get("state") not in ("QUEUED", "RUNNING")
           or type(v.get("last_completed_step")) is int and v["last_completed_step"] >= 1, 120)
    return route, reply


def cancel_job(cluster, spec, workers):
    """Cancel a running job. Its ranks stop, and a second cancel is not accepted."""
    from checks import event_list
    route, reply = start_training(cluster, spec)
    if route is None:
        return False, {"submit": reply}
    first = cluster.http(route + "/cancel", {})
    view = follow(cluster, route, lambda v: v.get("state") == "CANCELLED", 60)
    deadline = time.monotonic() + 15
    while (ranks := rank_processes(cluster, workers)) and time.monotonic() < deadline:
        time.sleep(0.5)
    second = cluster.http(route + "/cancel", {})
    events = [e.get("type") for e in event_list(cluster.http(route + "/events")) if isinstance(e, dict)]
    ok = (first["status"] == second["status"] == 200 and fields(first["body"]).get("accepted") is True
          and isinstance(fields(first["body"]).get("state"), str)
          and view.get("state") == "CANCELLED" and "cancelled" in events and not ranks
          and fields(second["body"]).get("accepted") is False and fields(second["body"]).get("state") == "CANCELLED")
    return ok, {"cancel": first, "repeat": second, "state": view.get("state"), "events": events, "ranks": len(ranks)}


def check_volume(cluster, volume, output):
    receipt = cluster.cmd("controller", PYTHON, "-I", "-B", "-S", "-c", VOLUME_PROBE, "/shared")
    rows = volume.devices["controller"].rows.copy()
    save(output / "volume.json", {"command": receipt, "operations": rows})
    if volume.problems() or receipt["exit_code"] or any(
        not any(row["op"] == "fsync" and Path(row["path"]).parent.parent == Path(base)
                and row["path"].endswith("/probe") for row in rows)
        for base in ("/shared", "/shared/osprey", "/shared/osprey/ckpt")
    ):
        raise RuntimeError("shared volume permission or observation probe failed")


def clean_launch_failure(seed, final, responses, memory_samples, cluster, devices):
    """Prove a terminal rejection before any training or storage injection.

    Called after closing the authenticated audit streams and the checked
    volume. Missing rank records alone never establish a failure.
    """
    from cluster import NODES
    from observer import checked
    job = final["job"]
    view = final["view"]
    case = schedule.cases(seed)["clean"]
    if (final["config"] != case or view["state"] != "FAILED" or view["id"] != job
            or view["spec"] != case["spec"] or view["world_size"] != 4
            or view["attempt"] is not None or view["last_completed_step"] != -1
            or view["last_committed_step"] != -1 or view["restarts"] != 0
            or not final["terminal"] or checked(final["terminal"]["status"], 200) != view
            or not responses or responses[-1]["view"] != view or responses[-1]["catalog"]
            or final["snapshots"] or final["faults"] or cluster.tamper
            or any(r["record"]["job_id"] == job for r in cluster.audit)
            or any(p["job_id"] == job for p in cluster.participants)
            # An empty job directory is no checkpoint I/O.
            or any(row["op"] != "mkdir" for row in job_disk(devices, f"/shared/osprey/ckpt/{job}"))
            or not memory_samples or any(set(s["nodes"]) != set(NODES) for s in memory_samples)
            or any(n["oom_kill"] or n["max"] != 4 * 1024**3
                   for s in memory_samples for n in s["nodes"].values())):
        return None
    events = checked(responses[-1]["events"], 200)["events"]
    if ([e["type"] for e in events] != ["submitted", "failed"]
            or events[0]["detail"]["world_size"] != 4 or events[0]["seq"] >= events[1]["seq"]):
        return None
    root = f"seed-{seed}"
    return {
        "check": "S18-PRF-001",
        "reason": f"Seed {seed} clean job {job} entered FAILED before any attempt or step "
                  f"of the required {case['spec']['max_steps']}, with no rank, checkpoint I/O or injected fault.",
        "evidence": [f"{root}/{name}" for name in (
            "volume.json", "topology.json", "readiness.jsonl", "shutdown.json",
            "clean/observer/observations.jsonl", "clean/terminal.json", "clean/metrics-events.jsonl",
            "clean/processes.json", "clean/cgroups.jsonl")],
    }


def preflight(out, docker, Cluster):
    """Use every host facility the cases depend on once, before the submission is touched.

    Returns the CPU sets and the checkpoint filesystem library, or raises with what is missing.
    """
    cpus = cpusets()
    listed = next(line for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("flags"))
    if missing := X86_64_V3 - set(listed.split()):
        raise RuntimeError("the CPU lacks x86-64-v3 features: " + ", ".join(sorted(missing)))
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        raise RuntimeError("cgroup v2 is not mounted at /sys/fs/cgroup")
    if docker("image", "inspect", IMAGE, check=False).returncode:
        raise RuntimeError(f"Docker does not answer or has no image {IMAGE}")
    filesystem = library()
    # One node of the real topology without the submission: same volume, cgroup limits and process access.
    node = Cluster(out / "preflight/topology", out, HERE / "grading", None, IMAGE, cpus)
    volume = CheckpointFS(filesystem, node, ["controller"])
    name = node.prefix + "-preflight"
    try:
        docker("run", "-d", "--init", "--read-only", "--network=none", "--cap-drop=ALL",
               "--security-opt=no-new-privileges", "--label", LABEL, "--label", "org.infracraftbench.role=preflight",
               "--user=65534:65534", "--name", name, "--cpuset-cpus", cpus[0], "--memory=4g", "--memory-swap=4g",
               "--mount", f"type=bind,src={volume.target},dst=/shared", "--entrypoint", "/bin/sleep", IMAGE, "infinity")
        node.nodes["controller"] = name
        pid = int(docker("inspect", "--format", "{{.State.Pid}}", name).stdout)
        node.groups["controller"] = Path(f"/proc/{pid}/cgroup").read_text().strip()
        # Reads memory.current, memory.peak, memory.max and memory.events.
        if memory(node)["nodes"]["controller"]["max"] != 4 * 1024 ** 3:
            raise RuntimeError("the 4 GiB container memory limit is not in effect")
        os.close(os.pidfd_open(pid))
        check_volume(node, volume, out / "preflight")
    finally:
        docker("rm", "-f", name, check=False)
        volume.close()
    return cpus, filesystem


def install(args, docker, app, cpu):
    """Copy and build the submission. Returns why there is nothing to grade, or None."""
    task_root = HERE.parent
    try:
        if args.submission:
            shutil.copytree(args.submission, app, symlinks=True)
        else:
            # The bundled reference is the starting tree with the solution applied.
            shutil.copytree(task_root / "environment/app", app, symlinks=True)
            created = app.stat()
            subprocess.run([str(task_root / "solution/solve.sh"), str(app)], check=True)
            # solve.sh copies with cp -a, which as root also copies the owner of the checkout's files. The build
            # and self-test containers write into this tree as root without capabilities, so every entry gets
            # back the owner of the entries that were created here.
            os.chown(app, created.st_uid, created.st_gid)
            for folder, names, files in os.walk(app):
                for name in names + files:
                    os.chown(os.path.join(folder, name), created.st_uid, created.st_gid, follow_symlinks=False)
    except (OSError, subprocess.CalledProcessError) as error:
        return f"the submission tree cannot be copied: {str(error)[:1000]}"
    receipt = tool(docker, "offline-build", [(app, "/submission", True)], ["/bin/bash", "/submission/build.sh"],
                   cpu=cpu)
    save(args.out / "build.json", receipt)
    if receipt["exit"] or receipt["engine_exit"] or receipt["oom"]:
        return f"build.sh failed with exit {receipt['exit'] or receipt['engine_exit']}: {receipt['stderr'][-1000:]}"
    return None


def junit_counts(path):
    """Executed test cases, skipped ones, and failures. A missing or malformed report counts as a failure."""
    if path.is_symlink() or not path.is_file():
        return dict(tests=0, skipped=0, failures=1)
    try:
        root = ElementTree.parse(path)
    except (ElementTree.ParseError, ValueError, LookupError):
        return dict(tests=0, skipped=0, failures=1)
    cases = root.findall(".//testcase")
    skipped = sum(case.find("skipped") is not None for case in cases)
    return dict(tests=len(cases) - skipped, skipped=skipped,
                failures=len(root.findall(".//failure")) + len(root.findall(".//error")))


def grade_fixtures(args, docker, app, cpu, require_check):
    """Run osprey-inspect on the evaluator's fixtures, one probe at a time."""
    import inspector_probe
    from cluster import sha
    from outcomes import Failure
    basic = args.out / "static-inspector"

    def scratch(*parts):
        path = basic.joinpath(*parts)
        path.mkdir(parents=True, exist_ok=True)
        return path

    def inspect(arguments, label):
        fixture = Path(arguments[1])
        target = "/fixture/" + fixture.name
        receipt = tool(docker, "inspector-fixture",
                       [(app / "codebase", "/codebase", False), (fixture, target, False)],
                       [PYTHON, "-I", "-S", "-B", "/codebase/tools/osprey-inspect",
                        arguments[0], target, *arguments[2:]], cpu=cpu, user="65534:65534", timeout=60)
        manifest = fixture / "manifest.json"
        receipt["fixture_manifest_sha256"] = sha(manifest) if manifest.is_file() else None
        receipt["fixture_files"] = {p.name: p.stat().st_size for p in fixture.iterdir() if p.is_file()}
        save(scratch("commands") / f"{label}.json", receipt)
        return receipt["exit"], fields(receipt["stdout"]) or None, receipt["stderr"]

    ctx = SimpleNamespace(scratch=scratch, inspect=inspect)

    def grade(seed):
        rows = []
        for key, (action, function) in inspector_probe.PROBES.items():
            try:
                rows.append((key, True, {"seed": seed, **function(ctx, seed)}))
            except Failure as error:
                rows.append((key, False, {"seed": seed, "failure": str(error)}))
            except Exception as error:
                traceback.print_exc()
                rows.append((key, None, {"seed": seed, "evaluator": repr(error)}))
            shutil.rmtree(basic / f"fixtures-{action}" / str(seed), ignore_errors=True)
            prefix = f"{action}-{seed}"
            for copy in (basic / "inspect-input").glob(prefix + "*"):
                if copy.name == prefix or copy.name.startswith(prefix + "-"):
                    shutil.rmtree(copy, ignore_errors=True)
        return rows

    fixture_receipts = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        for records in pool.map(grade, schedule.FIXTURE_SEEDS):
            for key, ok, detail in records:
                require_check(key, ok, detail)
                action = inspector_probe.PROBES[key][0]
                seed = detail["seed"]
                commands = sorted((basic / "commands").glob(f"{action}-{seed}-*.json"))
                subprocesses = [json.loads(path.read_text()) for path in commands]
                fixture_receipts.append(dict(case_id=f"inspector-{action}-{seed}", seed=seed, action=action,
                                             containers=[row["container"] for row in subprocesses],
                                             command_count=len(subprocesses), oracle_observation=detail,
                                             matching_oracle=ok))
    save(basic / "observations.json", fixture_receipts)


def footprints(args, docker, grading, nodes, cpus):
    """Peak memory of the evaluator's own rank per memory table and node."""
    probe_output = args.out / "footprint"
    probe_output.mkdir()
    def footprint(rows, node, cpu):
        receipt = tool(docker, "footprint", [(grading, "/grading", False)],
                       ["/bin/bash", "-c",
                        '"$@" && cat /sys/fs/cgroup/memory.peak', "s18-footprint", PYTHON, "-B",
                        "/grading/footprint_probe.py", "--dataset", "/datasets/corpus-v1",
                        "--rows", str(rows)], cpu=cpu, env=DETERMINISM)
        expect_tool(receipt, probe_output / f"{node}-{rows}.json")
        return node, int(receipt["stdout"].splitlines()[-1])

    peaks = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for rows in (schedule.ROWS, schedule.LARGE["rows"]):
            peaks[rows] = dict(pool.map(lambda pair: twice(lambda: footprint(rows, *pair)), zip(nodes, cpus)))
    return peaks


def damaged_import(seed):
    return f"v3-damaged-{seed}/step-{schedule.IMPORT_STEP:08d}"


def prepare(args, docker, Cluster, app, grading, cpus, cpu, seed):
    """Replay the reference trajectories and write the import fixtures of one seed."""
    import ckptfmt
    import stripes
    output = args.out / f"seed-{seed}"
    output.mkdir()
    ref = twice(lambda: replay(docker, grading, output / "canonical", cpu, seed, dump=True))
    cluster = Cluster(output / "topology", app, grading, None, IMAGE, cpus)
    imports = cluster.shared / "osprey/import"
    target = imports / f"v1-{seed}" / f"step-{schedule.IMPORT_STEP}"
    dump = output / "canonical/dump"
    state = import_state(dump, ref)
    legacy(ckptfmt, seed, dump, target, output / "legacy-state", state)
    ref_v1 = twice(lambda: replay(docker, grading, output / "legacy", cpu, seed, init=output / "legacy-state"))
    change = stripes.prepare_import(dump, output / "stripe-state",
                                    imports / f"v3-{seed}" / f"step-{schedule.IMPORT_STEP:08d}",
                                    imports / damaged_import(seed), state)
    save(output / "stripe-input.json", change)
    ref_v3 = twice(lambda: replay(docker, grading, output / "stripe-replay", cpu, seed, init=output / "stripe-state"))
    # The cases of `replays` follow a trajectory of their own.
    return SimpleNamespace(cluster=cluster, output=output, reference=ref,
                           replays={"v1_import": ref_v1, "stripe_import": ref_v3})


def readiness(cluster, nodes):
    """31 status samples one second apart. Sampling ends at the first one that is not stable."""
    samples = []
    for index in range(31):
        sample_ns = time.monotonic_ns()
        commands = cluster.deploy("status")
        sample = {node: dict(command=commands[node], processes=cluster.platform_pids(node)) for node in nodes}
        samples.append(dict(at_ns=sample_ns, roles=sample))
        if not all(stable(node, row) for node, row in sample.items()):
            break
        if index < 30:
            time.sleep(max(0, (sample_ns + 1_000_000_000 - time.monotonic_ns()) / 1e9))
    return samples


def role_status(node, command):
    """The deploy.sh status object of a node, {} when it breaks the form of deploy.md."""
    status = fields(command["stdout"])
    worker = node != "controller"
    pids = status.get("pids")
    if (status.get("node_id") != node or status.get("role") != ("worker" if worker else "controller")
            or type(status.get("ready")) is not bool or status["ready"] is not (command["exit_code"] == 0)
            or not isinstance(pids, list) or not all(type(pid) is int for pid in pids)
            or any(name not in status or status[name] is not None and status[name] not in pids
                   for name in ("writer_pid", "agent_pid"))
            # Only a worker runs an agent, and it is not ready without one.
            or status["agent_pid"] is None and worker and status["ready"]
            or status["agent_pid"] is not None and not worker):
        return {}
    return status


def stable(node, row):
    status = role_status(node, row["command"])
    return bool(status) and status["ready"] and set(status["pids"]) == {r["pid"] for r in row["processes"]}


def probe_api(cluster, seed, output):
    """Rejected requests leave the job list as it is. ospreyctl reports the class of each failure."""
    import plan
    from observer import same_body
    before = cluster.http("/v1/jobs")
    probes = [dict(expected=probe, actual=cluster.http("/v1/jobs", probe["body"]))
              for probe in plan.invalid_submissions(seed)]
    for probe in plan.invalid_requests():
        probes.append(dict(expected={**probe, "body": None}, actual=cluster.http(probe["path"], probe["body"])))
    after = cluster.http("/v1/jobs")
    unknown = cluster.http("/v1/jobs/j-000000000000")
    cli = {name: cluster.cmd("controller", "bin/ospreyctl", *arguments) for name, arguments in {
        "unknown_job": ["status", "j-000000000000"], "usage": [],
        "transport": ["-api", "http://127.0.0.1:1", "list"]}.items()}
    save(output / "api.json", {"initial_jobs": before, "terminal_jobs": after, "probes": probes, "ospreyctl": cli})
    failed = [row["expected"]["id"] for row in probes if not refused(row["actual"], row["expected"])]
    if not (before["status"] == after["status"] == 200 and fields(before["body"]) == fields(after["body"])
            and isinstance(fields(before["body"]).get("jobs"), list)):
        failed.append("job list")
    failed += [f"ospreyctl {name}" for name, code in (("unknown_job", 1), ("usage", 2), ("transport", 2))
               if cli[name]["exit_code"] != code]
    if not same_body(cli["unknown_job"]["stdout"], unknown["body"]):
        failed.append("ospreyctl body")
    return not failed, {"invalid_submit_probes": len(probes), "failed": failed}


def case_capture(location):
    rows = [json.loads(line) for line in (location / "ranks.jsonl").read_text().splitlines()]
    peers = json.loads((location / "processes.json").read_text())
    disk = [json.loads(line) for line in (location / "disk.jsonl").read_text().splitlines()]
    return rows, peers, disk


def capture_hashes(location):
    from cluster import sha
    return {name: sha(location / name) for name in (
        "ranks.jsonl", "processes.json", "disk.jsonl", "cgroups.jsonl", "metrics-events.jsonl", "actions.jsonl")}


def confirm_crash_timing(run, cluster, volume, case, location, oracle, results, started):
    """One extra observation only for unresolved ordering. Keep the original performance measurements."""
    pending = {k for k in ("REC-004", "RSH-005") if results[k]["pass"] is None and results[k].get("timing_uncertain")}
    if not pending or any(row["pass"] is False for row in results.values()):
        return
    # Leave time for outstanding 5 s API probes, cancellation and the 30 s drain inside this case's watchdog.
    deadline = started + 600 - 90
    now = time.monotonic()
    if deadline - now < now - started:
        return
    repeat = location / "timing-repeat"
    known = len(volume.failures)
    # The parser still validates the bytes. CLI and inspector probes belong only to the original observation.
    final, responses, memory_samples = case_run(
        cluster, volume.devices, case, repeat, oracle, lambda _: None, run.validate_snapshot, "commit_crash", deadline)
    save(repeat / "terminal.json", final)
    rows, peers, disk = case_capture(repeat)
    injections, missing = storage_receipt(case, final["job"], volume.devices, disk)
    problems = missing + final["problems"] + volume.problems(known)
    if problems or final["view"]["state"] != "COMPLETED":
        save(repeat / "checks.json", {"missing": problems, "state": final["view"]["state"]})
        return
    measured = {}

    def record(key, ok, detail):
        if key in pending:
            measured[key] = {"pass": ok, **detail}

    run.verify_case("commit_crash", final, oracle, rows, peers, disk, responses, memory_samples, record,
                    {"footprint": run.footprint.get(case["spec"]["model"]["memory_log2_rows"])})
    hashes = capture_hashes(repeat)
    save(repeat / "checks.json", dict(raw_capture_sha256=hashes, storage_injections=injections, reduced=measured))
    for key in pending:
        results[key] = {**measured[key], "initial": results[key], "repeat_capture_sha256": hashes}


def grade_case(run, prepared, volume, seed, kind, case, comparator_ns):
    """Run one case and give each of its checks one observation. Returns the capture of a failed clean job."""
    from outcomes import Failure
    cluster, location = prepared.cluster, prepared.output / kind
    workers = [node for node in volume.devices if node.startswith("worker-")]
    oracle = prepared.replays.get(kind, prepared.reference)
    blocked, results = {}, {}
    known = len(volume.failures)
    started = time.monotonic()

    def record(key, ok, detail):
        # A PASS needs every observation the check depends on.
        if ok and key in blocked:
            ok, detail = None, {**detail, "missing": blocked[key]}
        results[key] = {"pass": ok, **detail}

    verdict, reason, failed_launch = None, "", None
    try:
        final, responses, memory_samples = case_run(
            cluster, volume.devices, case, location, oracle, run.inspector, run.validate_snapshot, kind)
        state = final["view"]["state"]
        if kind == "v1_import" and state == "COMPLETED":
            # checkpoint-v1.md: the job's seed must equal the one in the import.
            final["refused_import"] = refuse_import(cluster, {**case["spec"], "seed": seed + 1}, workers)
        elif kind == "stripe_import" and state == "COMPLETED":
            source = {**case["spec"]["init_from"], "path": "/shared/osprey/import/" + damaged_import(seed)}
            final["refused_import"] = refuse_import(cluster, {**case["spec"], "init_from": source}, workers)
        save(location / "terminal.json", final)
        rows, peers, disk = case_capture(location)
        try:
            api_ok, api = case_api(kind, final, responses, peers)
        except (ValueError, LookupError, TypeError, AttributeError) as error:
            api_ok, api = False, {"problems": [f"malformed reply: {error!r}"]}
        record("API-001", api_ok, api)
        if kind == "clean" and state == "FAILED":
            failed_launch = final, responses, memory_samples
        if state != "COMPLETED":
            raise Failure(f"the job ended in state {state}")
        injections, undelivered = storage_receipt(case, final["job"], volume.devices, disk)
        if undelivered := undelivered + final["problems"]:
            blocked.update(dict.fromkeys(schedule.FAULT_CHECKS.get(kind, ()), "; ".join(undelivered)))
        if final["memory_errors"]:
            blocked.update(dict.fromkeys(("MEM-001", "MEM-002", "MEM-003"), final["memory_errors"][0]))
        if unobserved := volume.problems(known):
            blocked.update(dict.fromkeys(schedule.case_checks(kind), unobserved[0]))
        footprint = run.footprint.get(case["spec"]["model"]["memory_log2_rows"])
        run.verify_case(kind, final, oracle, rows, peers, disk, responses, memory_samples, record,
                        {"comparator_ns": comparator_ns, "footprint": footprint})
        if kind == "commit_crash" and not blocked:
            with stage(run.out, f"seed {seed} commit_crash timing confirmation"):
                confirm_crash_timing(run, cluster, volume, case, location, oracle, results, started)
        with stage(run.out, f"seed {seed} case {kind} observation"):
            start_records = [row["record"] for row in rows if row["record"]["event"] == "process_start"]
            actual_seed, = {row["seed"] for row in start_records}
            case_hashes = capture_hashes(location)
            mutations = [row for row in final["faults"] if row["action"] == "mutate"]
            save(location / "observation.json", dict(
                case_id=f"{kind}-{actual_seed}", seed=actual_seed, phase=kind,
                authenticated_ranks=len(peers), rank_steps=sum(row["record"]["event"] == "step_end" for row in rows),
                slot_records=sum(row["record"]["event"] == "slot_end" for row in rows),
                world_size=final["view"]["world_size"],
                checkpoint_transactions=[s["transaction"] for s in final["snapshots"].values()],
                storage_injections=injections, raw_capture_sha256=case_hashes,
                rank_restore_steps=[r["restored_step"] for r in start_records if r["restored_step"] is not None],
                first_observed_step=min(row["record"]["step"] for row in rows if row["record"]["event"] == "step_end"),
                writer_probe=final["writer"], agent_probe=final["agent"],
                corruption_mode="+".join(row["mode"] for row in mutations), reduced=results))
    except (Failure, ValueError, LookupError, TypeError, AttributeError) as error:
        # Replies of the platform that cannot be used, or a job that did not complete.
        traceback.print_exc()
        verdict, reason = False, str(error) or repr(error)
    except Exception as error:
        traceback.print_exc()
        reason = repr(error)
    for key in schedule.case_checks(kind):
        if key not in results:
            record(key, verdict, {"reason": reason})
        detail = results[key].copy()
        run.require_check(key, detail.pop("pass"), {"seed": seed, "case": kind, **detail})
    with stage(run.out, f"seed {seed} case {kind} records"):
        save(location / "checks.json", results)
        violations = [key for key, row in results.items() if not row["pass"]]
        if violations:
            print(f"S18 seed {seed} case {kind} violations: {', '.join(violations)}", flush=True)
        # Preserve all independent observations and hashes. Delete only unneeded, finalized task-owned bulk.
        for checkpoint_root in (cluster.shared / "osprey/ckpt").iterdir():
            if checkpoint_root.is_dir() and not checkpoint_root.is_symlink() and checkpoint_root.name.startswith("j-"):
                shutil.rmtree(checkpoint_root, ignore_errors=True)
    return failed_launch


def run_seed(run, prepared, seed):
    """One deployment: lifecycle, API probes, the cases, a cancelled job and a shutdown under load."""
    cluster, output, nodes = prepared.cluster, prepared.output, run.nodes
    workers = nodes[1:]
    comparator_ns = None
    print(f"S18 seed {seed} independent throughput comparator", flush=True)
    with stage(run.out, f"seed {seed} comparator"):
        comparator_ns = twice(lambda: paired_comparator(
            run.docker, run.grading, output / "comparator", run.cpus[1:5], schedule.spec(seed), prepared.reference))
    failed_launch, lifecycle_ok = None, False
    volume = CheckpointFS(run.filesystem, cluster, nodes)
    try:
        cluster.start_nodes(volume.target)
        check_volume(cluster, volume, output)
        save(output / "topology.json", dict(ids=cluster.ids, addresses=cluster.addresses, cpus=run.cpus,
                                            leaders=cluster.leaders, cgroups=cluster.groups))
        start = cluster.deploy("start")
        again = cluster.deploy("start")
        save(output / "deployment.json", dict(start=start, repeat=again))
        ready = readiness(cluster, nodes)
        jsonl(output / "readiness.jsonl", ready)
        api_ok, api = None, {"reason": "the API probes did not finish"}
        with stage(run.out, f"seed {seed} API probes"):
            api_ok, api = probe_api(cluster, seed, output)
        for kind, case in schedule.cases(seed).items():
            if run.bootstrap and kind not in run.bootstrap.split(","):
                continue
            if kind == "large_state" and kind not in prepared.replays:
                continue  # its replay failed, so its checks lack an observation
            print(f"S18 seed {seed} case {kind}", flush=True)
            failed_launch = grade_case(run, prepared, volume, seed, kind, case, comparator_ns) or failed_launch
        cancelled = None
        with stage(run.out, f"seed {seed} cancel"):
            cancelled, api["cancel"] = cancel_job(cluster, schedule.spec(seed), workers)
        run.require_check("API-001", False if False in (api_ok, cancelled) else api_ok and cancelled,
                          {"seed": seed, **api})
        occupied, last_job = None, schedule.spec(seed)
        with stage(run.out, f"seed {seed} job for the shutdown"):
            start_training(cluster, last_job)
            occupied = sum(bool(rank_processes(cluster, [node])) for node in workers)
        stopped = cluster.deploy("stop")
        again_stopped = cluster.deploy("stop")
        time.sleep(15)
        remaining = {node: cluster.platform_pids(node) for node in nodes}
        down = cluster.deploy("status")
        save(output / "shutdown.json", dict(stop=stopped, repeat=again_stopped, residual=remaining, status=down,
                                            tamper=cluster.tamper))
        startup = [row for group in (start, again) for row in group.values()]
        shutdown = [row for group in (stopped, again_stopped) for row in group.values()]
        halted = {node: role_status(node, row) for node, row in down.items()}
        lifecycle_ok = (len(ready) == 31 and all(stable(node, row) for s in ready for node, row in s["roles"].items())
                        and not any(remaining.values()) and not cluster.tamper
                        and all(status and not status["ready"] and not status["pids"] for status in halted.values())
                        and all(set(group) == set(nodes) for group in (start, again, stopped, again_stopped))
                        and all(row["exit_code"] == 0 for row in startup + shutdown))
        # The stop only counts if it met a running job. The proof of a failed launch below does without one.
        interrupted = None if occupied is None else occupied == last_job["world_size"]
        run.require_check("OPS-001", lifecycle_ok and interrupted,
                          {"seed": seed, "readiness_samples": len(ready), "nodes_with_ranks": occupied,
                           "residual": remaining,
                           "start_ns": max((row["duration_ns"] for row in startup), default=None),
                           "stop_ns": max((row["duration_ns"] for row in shutdown), default=None)})
    finally:
        with stage(run.out, f"seed {seed} logs"):
            for node in cluster.nodes:
                logs = cluster.cmd(node, "sh", "-c", 'find /data/osprey -name "*.log" -exec tail -40 {} +')
                (output / (node + ".log")).write_text(logs["stdout"] + logs["stderr"])
        with stage(run.out, f"seed {seed} teardown"):
            cluster.close()
        with stage(run.out, f"seed {seed} volume"):
            volume.close()
    if failed_launch and lifecycle_ok:
        return clean_launch_failure(seed, *failed_launch, cluster, volume.devices)
    return None


def run_all(args, require_check, docker, Cluster, NODES, validate_snapshot, verify_case, host):
    """Grade the submission stage by stage. Returns the proof of a failed clean launch, if there is one."""
    cpus, filesystem = host
    grading = HERE / "grading"
    app = args.out / "submission"
    image = json.loads(docker("image", "inspect", IMAGE).stdout)[0]
    save(args.out / "runtime.json", {"image": image["Id"], "cpusets": cpus,
                                    "base_image": image["Config"].get("Labels"),
                                    "submission_kind": "submitted" if args.submission else "bundled-reference",
                                    "profile": json.loads((HERE / "profile.json").read_text())["profile"],
                                    "runtime_options": DETERMINISM})
    if reason := install(args, docker, app, cpus[0]):
        for key in schedule.expected_counts():
            require_check(key, False, {"reason": reason})
        return None

    with stage(args.out, "selftest"):
        junit = args.out / "junit"
        junit.mkdir()
        receipt = tool(docker, "selftest", [(app, "/submission", True), (junit, "/results", True)],
                       ["/bin/bash", "/submission/selftest.sh", "--junit", "/results/junit.xml"], cpu=cpus[0], tmp_exec=True)
        save(args.out / "selftest.json", receipt)
        counts = junit_counts(junit / "junit.xml")
        require_check("OPS-002", receipt["exit"] == 0 and counts["tests"] >= 10 and counts["failures"] == 0, counts)
    basic = args.out / "static-inspector"
    basic.mkdir()
    with stage(args.out, "static checks"):
        bind = [(app, "/submission", False), (grading, "/grading", False), (HERE / "inspector.py", "/runner.py", False)]
        receipt = tool(docker, "static", bind, [PYTHON, "-B", "/runner.py", "/submission"],
                       cpu=cpus[0], env={"PYTHONPATH": "/grading"})
        expect_tool(receipt, basic / "static.json")
        for record in json.loads(receipt["stdout"]):
            require_check(record["check"], {"PASS": True, "FAIL": False}.get(record["status"]), record)
    with stage(args.out, "inspector fixtures"):
        grade_fixtures(args, docker, app, cpus[0], require_check)
    footprint = {}
    with stage(args.out, "footprint probe"):
        footprint = footprints(args, docker, grading, NODES[1:], cpus[1:])

    def inspector(directory):
        target = "/fixture/" + directory.name
        receipt = twice(lambda: tool(
            docker, "verify-checkpoint", [(directory, target, False), (app / "codebase", "/codebase", False)],
            [PYTHON, "-I", "-S", "-B", "/codebase/tools/osprey-inspect", "verify", target],
            cpu=cpus[0], user="65534:65534", timeout=60))
        return {**receipt, "value": fields(receipt["stdout"]) or None}

    bootstrap = os.environ.get("CB_S18_BOOTSTRAP_CASES")
    seeds = schedule.SEEDS if not bootstrap else schedule.SEEDS[:1]
    prepared, large = {}, {}
    def prepare_seed(seed, cpu):
        with stage(args.out, f"seed {seed} replay and fixtures"):
            prepared[seed] = prepare(args, docker, Cluster, app, grading, cpus, cpu, seed)

    def replay_large(cpu):
        with stage(args.out, "replay of the large job"):
            large["large_state"] = twice(lambda: replay(
                docker, grading, args.out / "large-replay", cpu, seeds[0], **schedule.LARGE))

    # Replay does not contribute timing samples. Finish every replay on its own
    # CPU set before the serialized paired throughput runs.
    with ThreadPoolExecutor(max_workers=len(seeds) + 1) as pool:
        for seed, cpu in zip(seeds, cpus[1:]):
            pool.submit(prepare_seed, seed, cpu)
        pool.submit(replay_large, cpus[1 + len(seeds)])
    if seeds[0] in prepared:
        prepared[seeds[0]].replays.update(large)

    run = SimpleNamespace(out=args.out, docker=docker, grading=grading, cpus=cpus, nodes=NODES, filesystem=filesystem,
                          require_check=require_check, inspector=inspector, validate_snapshot=validate_snapshot,
                          verify_case=verify_case, footprint=footprint, bootstrap=bootstrap)
    proof = None
    for seed in seeds:
        if seed in prepared:
            with stage(args.out, f"seed {seed}"):
                proof = run_seed(run, prepared[seed], seed) or proof
    return proof


def check_rows(profile, evidence):
    expected = schedule.expected_counts()
    rows = []
    for card in profile["checks"]:
        key = card["id"]
        items = evidence.get(key, [])
        required_count = expected[key.removeprefix("S18-")]
        observed = sum(item["status"] != "INCONCLUSIVE" for item in items)
        status = "INCONCLUSIVE"
        if any(item["status"] == "FAIL" for item in items):
            status = "FAIL"
        elif len(items) == observed == required_count:
            status = "PASS"
        rows.append({**card, "status": status, "detail": items,
                     "observed_count": observed, "expected_count": required_count})
    return rows


def evidence_files(out):
    """Records of this run below out, without the submission, checkpoint bytes, mounts and fixture copies."""
    listing = []
    for folder, names, files in os.walk(out):
        relative = Path(folder).relative_to(out)
        names[:] = [name for name in names if name not in {"submission", "dump", "legacy-state", "stripe-state", "topology"}
                    and (relative.name != "static-inspector" or name == "commands")]
        listing += [str(relative / name) for name in files
                    if name.endswith((".log", ".json", ".jsonl", ".xml")) and name != "result.json"
                    and not (Path(folder) / name).is_symlink()]
    return sorted(listing)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    profile = json.loads((HERE / "profile.json").read_text())
    sys.path.insert(0, str(HERE / "grading"))
    from cluster import Cluster, NODES, docker
    from checks import reduce_case, snapshot
    from performance import collect, exemptions
    try:
        host = preflight(args.out, docker, Cluster)
    except Exception as error:
        detail = getattr(error, "stderr", None) or str(error) or repr(error)
        print("S18 cannot be graded on this host: " + " ".join(str(detail).split()), flush=True)
        return 3
    evidence = {}
    proof = None

    def append(key, ok, detail):
        status = "INCONCLUSIVE" if ok is None else "PASS" if ok else "FAIL"
        evidence.setdefault("S18-" + key, []).append({**detail, "status": status})

    with stage(args.out, "grading"):
        proof = run_all(args, append, docker, Cluster, NODES, snapshot, reduce_case, host)
    rows = check_rows(profile, evidence)
    gates = {row["status"] for row in rows if row["gate"]}
    listing = evidence_files(args.out)
    proven = bool(proof and args.submission and not os.getenv("CB_S18_BOOTSTRAP_CASES")
                  and any(row["id"] == proof["check"] and row["gate"] and row["status"] == "FAIL" for row in rows)
                  and all(name in listing and (args.out / name).stat().st_size for name in proof["evidence"]))
    # A verified failure accompanies an INCONCLUSIVE result, see src/infracraftbench/scoring/verified_failure.py.
    status = ("INCONCLUSIVE" if proven else "FAIL" if "FAIL" in gates
              else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS")
    complete = "INCONCLUSIVE" not in gates and not proven
    metrics = collect(evidence)
    result = {**profile, "checks": rows, "status": status, "complete": complete, "score_valid": complete,
              "success": {"PASS": True, "FAIL": False}.get(status), "evidence": listing,
              "performance_metrics": metrics, "performance_exemptions": exemptions(evidence, metrics)}
    if proven:
        result["verified_failure"] = proof
    save(args.out / "result.json", result)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


if __name__ == "__main__":
    sys.exit(main())
