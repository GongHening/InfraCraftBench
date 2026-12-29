"""Observes frozen Python and Gloo interfaces in a stage process."""
import functools
import hashlib
import json
import os
import pathlib
import socket
import sys
import time

CHECKPOINT_ROOT = "/shared/ckpt/"


def install():
    import torch.distributed as dist
    import safetensors.torch as safetensors

    rank = int(os.environ["HERON_STAGE"])
    attempt = os.environ["HERON_ATTEMPT_ID"]
    channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    channel.connect("/run/heron/telemetry.sock")
    state = {"control": None, "control_check": 0.0, "group": None}
    split = pathlib.Path("/run/heron/split.json")
    local = split.exists()

    def report(kind, **row):
        data = {"kind": kind, "clock_ns": time.monotonic_ns(), **row}
        channel.sendall(json.dumps(data, separators=(",", ":"), allow_nan=False).encode() + b"\n")

    def control():
        now = time.monotonic()
        if now >= state["control_check"]:
            state["control_check"] = now + 0.02
            path = pathlib.Path("/run/heron/control.json")
            try:
                state["control"] = json.loads(path.read_text())
            except FileNotFoundError:
                state["control"] = None
        row = state["control"]
        return row if row and row["ends"] > now else {}

    def record_imports():
        modules = []
        for name, module in sys.modules.copy().items():
            if name == "heron_workload" or name.startswith("heron_workload."):
                path = pathlib.Path(module.__file__).resolve()
                modules.append({"module": name, "path": str(path),
                                "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        report("imports", modules=modules)

    def init(function):
        @functools.wraps(function)
        def wrapper(*args, **kwargs):
            # A real network partition can fence a stage inside rendezvous.
            record_imports()
            result = function(*args, **kwargs)
            record_imports()
            state["group"] = kwargs["init_method"]
            report("group", backend=dist.get_backend(), rank=dist.get_rank(),
                   world_size=dist.get_world_size(), timeout_seconds=kwargs["timeout"].total_seconds(),
                   rendezvous_id=kwargs["init_method"])
            return result
        return wrapper

    def transport(operation, function):
        @functools.wraps(function)
        def wrapper(tensor, *args, **kwargs):
            field = "src" if operation == "recv" else "dst"
            peer = kwargs.get(field, args[0] if args else None)
            rule = control()
            if peer is not None and sorted((rank, peer)) == rule.get("link"):
                if rule.get("delay") and operation != "recv":
                    start = time.monotonic_ns()
                    time.sleep(rule["delay"])
                    report("link_delayed", peer=peer, duration_ns=time.monotonic_ns() - start)
            size = tensor.numel() * tensor.element_size()
            meta = {"dtype": str(tensor.dtype), "shape": list(tensor.shape)}
            if local:
                meta.update(rendezvous_id=state["group"], contiguous=tensor.is_contiguous())
            if operation != "recv":
                report("send", peer=peer, bytes=size, **meta)
            started = time.monotonic_ns()
            result = function(tensor, *args, **kwargs)
            if operation == "recv":
                report("recv", peer=peer, bytes=size, started_ns=started, **meta)
            return result
        return wrapper

    def sync(operation, function):
        @functools.wraps(function)
        def wrapper(fd):
            path = os.readlink(f"/proc/self/fd/{fd}")
            if not path.startswith(CHECKPOINT_ROOT):
                return function(fd)
            rule = control()
            if attempt == rule.get("hold_attempt") and rule.get("hold_path") in path:
                report("durability_held", path=path)
                time.sleep(min(rule["hold_seconds"], max(0, rule["ends"] - time.monotonic())))
            result = function(fd)
            report("fs", op=operation, path=path, result=0)
            return result
        return wrapper

    def rename(operation, function):
        @functools.wraps(function)
        def wrapper(src, dst, *args, **kwargs):
            result = function(src, dst, *args, **kwargs)
            target = os.path.abspath(dst)
            if target.startswith(CHECKPOINT_ROOT):
                report("fs", op=operation, path=os.path.abspath(src), target=target, result=0)
            return result
        return wrapper

    def file_operation(operation, function):
        @functools.wraps(function)
        def wrapper(src, *args, **kwargs):
            result = function(src, *args, **kwargs)
            path = os.path.abspath(src)
            if path.startswith(CHECKPOINT_ROOT):
                report("fs", op=operation, path=path, result=0)
            return result
        return wrapper

    def save_file(function):
        @functools.wraps(function)
        def wrapper(tensors, filename, metadata=None):
            result = function(tensors, filename, metadata)
            path = os.path.abspath(filename)
            if path.startswith(CHECKPOINT_ROOT):
                report("fs", op="write_close", path=path, result=0)
            return result
        return wrapper

    def opened(event, args):
        # Record the observed bytes open flags before delegating the open itself.
        if event != "open" or isinstance(args[0], int):
            return
        path = os.fsdecode(args[0])
        if path.startswith(CHECKPOINT_ROOT) and args[2] & os.O_ACCMODE == os.O_RDONLY:
            report("fs", op="open_read", path=path)

    dist.init_process_group = init(dist.init_process_group)
    for operation in ("isend", "send", "recv"):
        setattr(dist, operation, transport(operation, getattr(dist, operation)))
    for operation in ("fsync", "fdatasync"):
        setattr(os, operation, sync(operation, getattr(os, operation)))
    os.replace = rename("rename", os.replace)
    os.rename = rename("rename", os.rename)
    for operation in ("mkdir", "rmdir", "unlink"):
        setattr(os, operation, file_operation(operation, getattr(os, operation)))
    safetensors.save_file = save_file(safetensors.save_file)
    original_load = safetensors.load_file

    @functools.wraps(original_load)
    def load_file(filename, *args, **kwargs):
        path = os.path.abspath(filename)
        if path.startswith(CHECKPOINT_ROOT):
            report("tensor_deserialize", path=path)
        return original_load(filename, *args, **kwargs)

    safetensors.load_file = load_file
    sys.addaudithook(opened)
    # The audit collector runs independently of the telemetry reader. Mirror
    # only training boundaries on the same FIFO as Gloo sends and receives.
    # The evaluator checks these against the unmodified audit records by seq.
    from heron_workload.audit import Audit
    emit = Audit.emit

    @functools.wraps(emit)
    def observed_emit(client, event, **payload):
        if event == "step_end" or (event == "fwd_begin" and payload.get("mb") == 0):
            report("audit_boundary", event=event, step=payload["step"], seq=client.sequence)
        return emit(client, event, **payload)

    Audit.emit = observed_emit
    if not local:
        return

    # Install after wrapping safetensors, before the job imports its model.
    from torch.optim import AdamW
    from heron_workload.state import _pack, tensor_digest

    target = json.loads(split.read_text())["step"]
    update = AdamW.step
    step_end = Audit.step_end
    destroy = dist.destroy_process_group

    def wait_for_release(before):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            rule = json.loads(split.read_text())
            if rule["phase"] == "done":
                return
            if before and rule["phase"] == "split" and rank in rule["released"]:
                return
            time.sleep(0.01)
        raise TimeoutError("observer did not release split optimizer update")

    @functools.wraps(update)
    def observed_update(optimizer, *args, **kwargs):
        parameters = [p for group in optimizer.param_groups for p in group["params"]]
        # Use AdamW's own counter, independent of the audit.
        step = int(optimizer.state.get(parameters[0], {}).get("step", 0))
        fields = {"step": step, "rendezvous_id": state["group"]}
        if step == target:
            packed = {}
            _pack(optimizer.state_dict(), packed)
            fields["optimizer"] = tensor_digest(packed)
            fields["inputs"] = tensor_digest({f"{i}/{name}": value for i, p in enumerate(parameters)
                                               for name, value in (("param", p), ("grad", p.grad))})
        report("adam_enter", **fields)
        if step == target:
            wait_for_release(True)
        result = update(optimizer, *args, **kwargs)
        report("adam_return", step=step, rendezvous_id=state["group"])
        return result

    @functools.wraps(step_end)
    def observed_end(client, step, *args, **kwargs):
        result = step_end(client, step, *args, **kwargs)
        if step == target and json.loads(split.read_text())["phase"] == "split":
            report("split_hold", step=step, rendezvous_id=state["group"])
            wait_for_release(False)
        return result

    @functools.wraps(destroy)
    def observed_destroy(*args, **kwargs):
        result = destroy(*args, **kwargs)
        if not dist.is_initialized():
            report("group_retired", rendezvous_id=state["group"])
            state["group"] = None
        return result

    AdamW.step = observed_update
    Audit.step_end = observed_end
    dist.destroy_process_group = observed_destroy


if "HERON_STAGE" in os.environ:
    install()
