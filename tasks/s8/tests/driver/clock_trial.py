"""Collect the S8 clock-skew plan from real guest wall clocks and testee pipes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import shutil
import subprocess
from pathlib import Path
import random
import sys
import time
import traceback

from cluster import BRIDGE, Cluster, docker

GRADING = Path(os.environ["S8_GRADING"])
sys.path.insert(0, str(GRADING))
from cells import FaultCells
from common import FAULT_CELLS, SEEDS
from harness import source_digest

NS = 1_000_000_000
MIB = 1 << 20


def setup(client, name, path, token):
    def call(op, *args):
        reply = client.request("call", process=name, op=op, args=args)
        if reply["outcome"] != "ok":
            raise RuntimeError(f"fixture {name}: {op}{args}: {reply}")
        return reply["values"]

    def write_file(path, token):
        fd, = call("open", path, "w")
        call("pwrite", fd, 0, MIB, token)
        call("fsync", fd)
        call("close", fd)

    call("mkdir", path)
    write_file(path + "/held", token)
    write_file(path + "/writer", token + 1)
    reader, = call("open", path + "/held", "r")
    call("unlink", path + "/held")
    writer, = call("open", path + "/writer", "rw")
    return reader, writer


def wall_sample(guest):
    before = time.monotonic_ns()
    wall_before = time.time_ns()
    measured = guest.request("clock")
    wall_after = time.time_ns()
    after = time.monotonic_ns()
    return (before + after) // 2, measured["realtime_ns"] - (wall_before + wall_after) // 2


def sample_offsets(cluster, origin, end):
    samples = []
    index = 0
    while origin + index * 5 * NS <= end:
        time.sleep(max(0, (origin + index * 5 * NS - time.monotonic_ns()) / NS))
        for host in ("m2", "o1"):
            measured, offset = wall_sample(cluster.guests[host])
            samples.append({"t": (measured - origin) / NS, "host": host, "offset_s": offset / NS})
        index += 1
    return samples


def trial(cluster, seed):
    rng = random.Random(f"clock-skew:{seed}")
    clients = []
    alignments = {host: cluster.guests[host].clock_alignment() for host in ("l1", "l2")}
    for number in range(4):
        host = f"l{number % 2 + 1}"
        name = f"clock-{number}"
        client = cluster.client(host, name, number)
        token = rng.getrandbits(48)
        handles = setup(client, name, f"/clock-{seed}-{number}", token)
        clients.append((host, name, client, token, *handles, 8 if number < 2 else 25))
    for host, chosen_offset in (("m2", 975_000_000), ("o1", -975_000_000)):
        guest = cluster.guests[host]
        _, actual_offset = wall_sample(guest)
        guest.request("adjust_clock", offset_ns=chosen_offset - actual_offset)
    time.sleep(0.03)
    probes = {host: cluster.guests[host].request("wall_probe") for host in ("m2", "o1")}
    (cluster.work / "clock-probes.json").write_text(json.dumps(probes, indent=2) + "\n")
    for language in ("go", "python"):
        spread = probes["m2"][language]["offset_ns"] - probes["o1"][language]["offset_ns"]
        if spread < 1_500_000_000:
            raise RuntimeError(f"{language} wall clock skew was not observed: {spread} ns")
    cells = FaultCells(cluster, alignments, f"clock-cells-{seed}", FAULT_CELLS)
    origin = time.monotonic_ns() - NS // 10
    cells.start(origin / NS, 24)

    def exercise(args):
        host, name, guest, token, reader, writer, pause = args
        offset = alignments[host]["offset_ns"]
        delay = pause if pause == 8 else 25.05
        stop = guest.request("pause", process=name, duration=delay)["start_ns"] + offset
        time.sleep(max(0, (stop + delay * NS - time.monotonic_ns()) / NS))
        resume = None
        deadline = time.monotonic() + 1
        while resume is None and time.monotonic() < deadline:
            resume = guest.request("pause_status", process=name)["end_ns"]
            if resume is None:
                time.sleep(0.01)
        if resume is None:
            raise RuntimeError(f"client {name} did not resume")
        resume += offset
        calls = (("pread", reader, 0, MIB), ("pwrite", writer, 0, MIB, token + 2), ("fsync", writer),
                 ("fstat", reader), ("fstat", writer), ("close", reader), ("close", writer))
        rows = []
        for op, *op_args in calls:
            answer = guest.request("call", process=name, op=op, args=op_args)
            row = {"client": name, "t": (round(answer["invoke"] * NS) + offset - origin) / NS,
                   "op": op, "outcome": answer["errno"] or answer["outcome"]}
            if op == "pread" and answer["outcome"] == "ok":
                length, sha256, _head = answer["values"]
                row.update(token=token, offset=0, length=int(length), sha256=sha256)
            rows.append(row)
        return {"client": name, "start": (stop - origin) / NS, "end": (resume - origin) / NS}, rows

    with ThreadPoolExecutor(max_workers=5) as pool:
        offset_samples = pool.submit(sample_offsets, cluster, origin, origin + 26 * NS)
        observed = list(pool.map(exercise, clients))
        offsets = offset_samples.result()
    return {"plan": "clock-skew", "seed": seed, "offsets": offsets,
            "pauses": [pause for pause, _ in observed],
            "handle_ops": [row for _, rows in observed for row in rows],
            **cells.finish(origin / NS)}, alignments


def collect(run_trial, version, description, separate_peer_routes=False):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--machine", required=True, type=Path)
    parser.add_argument("--submission", required=True, type=Path)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--cpus", required=True, type=lambda s: [int(cpu) for cpu in s.split(",")])
    parser.add_argument("--only-seed", choices=SEEDS, type=int, help="perform one development trial")
    args = parser.parse_args()
    digest = source_digest(args.submission)
    if digest != (args.machine / "source.sha256").read_text().strip():
        parser.error("machine image was built from a different source tree")
    args.work.mkdir(mode=0o700)
    Cluster.create_bridge()
    payload = {"schema": "s8-evidence-v1", "producer": "isolated-evaluator", "submission_sha256": digest,
               "driver_version": version, "topology": {}, "trials": []}
    for seed in ([args.only_seed] if args.only_seed else SEEDS):
        cluster = Cluster(args.work / str(seed), args.machine, args.cpus, separate_peer_routes=separate_peer_routes)
        budget = cluster.work / "volume-budgets.tmp"
        budget.write_text(json.dumps({node: guest.budget for node, guest in cluster.guests.items()}) + "\n")
        budget.rename(cluster.work / "volume-budgets.json")
        try:
            cluster.start()
            plan, alignment = run_trial(cluster, seed)
            payload["topology"] = {"nodes": cluster.nodes}
            payload["trials"].append(plan)
            (args.work / "observed-payload.json").write_text(json.dumps(payload, indent=2) + "\n")
            (cluster.work / "trial.json").write_text(json.dumps(plan, indent=2) + "\n")
            (cluster.work / "clock-alignment.json").write_text(json.dumps(alignment, indent=2) + "\n")
        except Exception:
            (cluster.work / "trial-error.txt").write_text(traceback.format_exc())
            print(f"seed {seed}: trial interrupted, see {cluster.work / 'trial-error.txt'}", file=sys.stderr)
        finally:
            cluster.close()
            for guest in cluster.guests.values():
                shutil.rmtree(guest.disk)
    docker("network", "rm", BRIDGE, stdout=subprocess.DEVNULL)
    if len(payload["trials"]) != (1 if args.only_seed else len(SEEDS)):
        raise SystemExit(2)
    (args.work / "payload.json").write_text(json.dumps(payload, indent=2) + "\n")


if __name__ == "__main__":
    collect(trial, "s8-dev-clock-v1", __doc__)
