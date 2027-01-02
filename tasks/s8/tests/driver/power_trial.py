"""Collect checkpoint state and guest power events across a coordinated power cut."""

from concurrent.futures import ThreadPoolExecutor
import errno
import json
import os
import random
import shutil
import threading
import time

from clock_trial import collect, MIB, NS
from cells import FaultCells
from common import FAULT_CELLS, POWER_CUT_RANGE_S, POWER_PERIODS

PLANT = ("m1", "m2", "m3", "c1", "c2", "c3", "c4")


class TesteeError(RuntimeError):
    pass


def call(guest, name, op, *args):
    return guest.request("call", process=name, op=op, args=args, timeout=16)


def checked(guest, name, op, *args):
    reply = call(guest, name, op, *args)
    if reply["outcome"] != "ok":
        raise TesteeError(f"{op}{args} from {name}: {reply}")
    return reply["values"]


def stage_files(guest, name, base, label, batch, observe_stage=None):
    reply = call(guest, name, "stage", base, label)
    if observe_stage is not None:
        observe_stage(reply)
    if reply["outcome"] != "ok":
        raise TesteeError(f"stage{(base, label)} from {name}: {reply}")
    stage, = reply["values"]
    for row in batch:
        size, token = row["size"], row["token"]
        fd, = checked(guest, name, "open", stage + "/" + row["path"], "w")
        for offset in range(0, size, MIB):
            length = min(MIB, size - offset)
            wrote, = checked(guest, name, "pwrite", fd, offset, length, token)
            if int(wrote) != length:
                raise TesteeError(f"{name} wrote {wrote} bytes of {length}")
        checked(guest, name, "close", fd)
    body = {"schema": "lattice-publish-manifest-v1",
            "files": [{"path": row["path"], "size": row["size"]} for row in batch]}
    return stage, json.dumps(body, separators=(",", ":"))


def stage_batch(guest, name, base, label, rng, observe_stage):
    batch = []
    for index in range(rng.randint(3, 8)):
        bounds = (4 * MIB + 1, 6 * MIB) if index % 3 == 0 else (MIB // 4, 2 * MIB)
        batch.append({"path": f"part-{index}", "size": rng.randint(*bounds), "token": rng.getrandbits(48)})
    stage, body = stage_files(guest, name, base, label, batch, observe_stage)
    return stage, body, batch


def read_publication(guest, target, namespace_testee, data_testee):
    observation = {"target": target, "exists": False, "files": []}
    initial = call(guest, namespace_testee, "stat", target)
    if initial["outcome"] == "err" and initial["errno"] == "ENOENT":
        return observation
    if initial["outcome"] != "ok":
        raise TesteeError(f"unable to establish whether publication {target} exists: {initial}")
    observation["exists"] = True
    pending = [("", initial["values"])]
    while pending:
        path, st = pending.pop()
        actual = f"{target.rstrip('/')}/{path}" if path else target
        if st[1] == "d":
            listing = call(guest, namespace_testee, "readdir", actual)
            if listing["outcome"] != "ok":
                raise TesteeError(f"unable to list {actual} after the cut: {listing}")
            values = listing["values"]
            for i in range(1, len(values), 3):
                rel = f"{path}/{values[i]}" if path else values[i]
                result = call(guest, namespace_testee, "stat", f"{target.rstrip('/')}/{rel}")
                if result["outcome"] != "ok":
                    raise TesteeError(f"unable to stat {target}/{rel} after the cut: {result}")
                pending.append((rel, result["values"]))
        else:
            size = int(st[3])
            slices = []
            opened = call(guest, data_testee, "open", actual, "r")
            if opened["outcome"] == "ok":
                fd, = opened["values"]
                for offset in range(0, size, 16 * MIB):
                    reply = call(guest, data_testee, "pread", fd, offset, min(16 * MIB, size - offset))
                    if reply["outcome"] != "ok":
                        break
                    length, sha256, _head = reply["values"]
                    slices.append({"offset": offset, "length": int(length), "sha256": sha256})
                call(guest, data_testee, "close", fd)
            observation["files"].append({"path": path, "size": size, "slices": slices})
    return observation


def recover_volume(guest):
    """Restore each inode's last complete flush image after the whole plant stops."""
    discarded = []
    durable_count = 0
    durable_bytes = 0
    restored = set()
    for path in sorted(guest.disk.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        st = path.stat()
        try:
            marker = os.getxattr(path, "user.infracraftbench.durable-image")
        except OSError as error:
            if error.errno != errno.ENODATA:
                raise
            path.unlink()
            discarded.append({"path": str(path.relative_to(guest.disk)), "before": st.st_size, "after": None})
            continue
        if st.st_ino in restored:
            continue
        if marker not in (b"0", b"1"):
            raise RuntimeError(f"invalid flush marker for {path}")
        image = guest.work / "snapshots" / f"{st.st_ino}.{marker.decode()}"
        if image.is_symlink() or not image.is_file():
            raise RuntimeError(f"missing or invalid flush image for {path}")
        with image.open("rb") as src, path.open("r+b") as dst:
            shutil.copyfileobj(src, dst)
            size = dst.tell()
            dst.truncate(size)
            dst.flush()
            os.fsync(dst.fileno())
        restored.add(st.st_ino)
        durable_count += 1
        durable_bytes += size
    return {"node": guest.work.name, "durable_files": durable_count, "durable_bytes": durable_bytes,
            "discarded": discarded}


def trial(cluster, seed):
    rng = random.Random(f"power-cut:{seed}")
    base = f"/power-{seed}"
    alignment = {host: cluster.guests[host].clock_alignment() for host in ("l1", "l2")}
    setup = cluster.client("l1", "power-setup", 0)
    checked(setup, "power-setup", "mkdir", base)
    writers = []
    for i in range(4):
        host = f"l{i % 2 + 1}"
        name = f"power-w{i}"
        writers.append((name, cluster.client(host, name, i), alignment[host]["offset_ns"], rng.getrandbits(64)))
    cut_at = rng.uniform(*POWER_CUT_RANGE_S)
    cells = FaultCells(cluster, alignment, f"power-cells-{seed}", FAULT_CELLS)
    origin = time.monotonic_ns() - NS // 10
    # The clients stop right after the cut, so that each of them leaves only one or two ambiguous mutations.
    cells.start(origin / NS + cut_at - 25, 25.5)
    stopping = threading.Event()

    def writer(args):
        name, guest, offset, seed = args
        schedule = random.Random(seed)
        records, errors, stages = [], [], []
        step = 0
        while step <= POWER_PERIODS and not stopping.is_set():
            t = step * cut_at / POWER_PERIODS
            if step == POWER_PERIODS:
                t -= schedule.uniform(0.1, 0.5)
            if stopping.wait(max(0, (origin - time.monotonic_ns()) / NS + t)):
                break
            label = f"{name}-{step}"
            step += 1
            def observe_stage(reply):
                stages.append({"client": name, "operation": "stage", "target": f"{base}/{label}",
                               "invoke": (round(reply["invoke"] * NS) + offset - origin) / NS,
                               "return": None if reply["lost"] else (round(reply["return"] * NS) + offset - origin) / NS,
                               "outcome": reply["outcome"], "errno": reply["errno"]})

            try:
                stage, body, batch = stage_batch(guest, name, base, label, schedule, observe_stage)
            except TesteeError as error:
                errors.append(str(error))
                if stages[-1]["outcome"] == "err" and stages[-1]["errno"] == "ENOSYS":
                    break
                continue
            if stopping.is_set():
                break
            result = call(guest, name, "publish", stage, body, label)
            records.append({
                "target": f"{base}/{label}",
                "invoke": (round(result["invoke"] * NS) + offset - origin) / NS,
                "return": None if result.get("lost") else (round(result["return"] * NS) + offset - origin) / NS,
                "outcome": result["outcome"], "files": batch,
            })
        return records, errors, stages

    with ThreadPoolExecutor(max_workers=4) as workers, ThreadPoolExecutor(max_workers=7) as power:
        pending = [workers.submit(writer, item) for item in writers]
        time.sleep(max(0, (origin - time.monotonic_ns()) / NS + cut_at))
        stopping.set()
        guests = [cluster.guests[name] for name in PLANT]
        signals = [guest.begin_cut() for guest in guests]
        cuts = [observed for _, observed in signals]
        list(power.map(lambda entry: entry[0].finish_cut(*entry[1]), zip(guests, signals)))
        storage = list(power.map(recover_volume, guests))
        (cluster.work / "power-storage.json").write_text(json.dumps(storage, indent=2) + "\n")
        list(power.map(lambda guest: guest.boot(), guests))
    captures = [task.result() for task in pending]
    for guest in guests:
        guest.request("inventory", inventory=cluster.inventory)
    restarting = [name for name, node in cluster.process_hosts.items() if node in PLANT]
    with ThreadPoolExecutor(max_workers=len(PLANT)) as pool:
        list(pool.map(cluster.launch, restarting))
    cluster.ready()
    power_events = []
    for host, cut in zip(PLANT, cuts):
        if cut is None:
            raise RuntimeError(f"no running guest to cut on {host}")
        power_events.extend([
            {"t": (cut - origin) / NS, "node": host, "action": "cut", "method": "container-sigkill-flush-images"},
            {"t": (cluster.guests[host].boot_at_ns - origin) / NS, "node": host, "action": "on", "method": "container-sigkill-flush-images"},
        ])
    (cluster.work / "power-writer-errors.json").write_text(json.dumps([errors for _, errors, _ in captures], indent=2) + "\n")
    publishes = sorted((row for records, _, _ in captures for row in records), key=lambda row: row["invoke"])
    stages = sorted((row for _, _, attempts in captures for row in attempts), key=lambda row: row["invoke"])
    targets = sorted({row["target"] for row in publishes + stages})
    namespace_testee, data_testee = "power-namespace", "power-readback"
    reader = cluster.client("l1", namespace_testee, 0, kind="c")
    cluster.client("l1", data_testee, 0, kind="py")
    post = [read_publication(reader, target, namespace_testee, data_testee) for target in targets]
    return {"plan": "power-loss", "seed": seed, "publishes": publishes, "stage_attempts": stages,
            "power": power_events, "post": post, **cells.finish(origin / NS)}, alignment


if __name__ == "__main__":
    collect(trial, "s8-dev-power-v1", __doc__)
