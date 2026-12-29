"""Start the evaluator topology on a private bridge with disposable guest disks."""

from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
import json
from pathlib import Path
import subprocess
import time
from urllib.request import build_opener, ProxyHandler

from host import BRIDGE, DOCKER, Guest, docker, isolated_bridge

SUBNET = "192.0.2"
OPENER = build_opener(ProxyHandler({}))


def inventory(addresses):
    procs = []
    for node in range(1, 4):
        host = addresses[f"m{node}"]
        for shard in range(4):
            ident = f"kv-{shard}-{node - 1}"
            procs.append(dict(id=ident, role="kv", host=host, port=18000 + shard,
                              http_port=28000 + shard, shard=shard, replica=node - 1,
                              data_dir=f"/data/{ident}"))
        procs.append(dict(id=f"meta-{node}", role="meta", host=host, port=18100,
                          http_port=28100, data_dir=f"/data/meta-{node}"))
    for node in range(1, 5):
        procs.append(dict(id=f"chunk-{node}", role="chunk", host=addresses[f"c{node}"],
                          port=18200, http_port=28200, volume="/data/volume"))
    procs.append(dict(id="gc-1", role="gc", host=addresses["o1"], http_port=28300, data_dir="/data/gc-1"))
    params = dict(shards=4, replication=3, chunk_size=4 << 20, lease_ms=10000, lease_grace_ms=5000, deadline_ms=10000)
    return dict(schema="lattice-inventory-v1", cluster_id="s8-evaluator", processes=procs, params=params)


def first_boot(guest):
    """Boot an empty guest, with one retry: no submission process has run in it yet."""
    try:
        guest.boot()
    except (RuntimeError, OSError, subprocess.SubprocessError):
        subprocess.run([*DOCKER, "rm", "-f", guest.name], capture_output=True)
        guest.boot()


class Cluster:
    def __init__(self, work, machine, cpus, separate_peer_routes=False):
        if len(set(cpus)) != len(cpus) or len(cpus) < 19:
            raise ValueError("the clock-skew topology needs at least 19 disjoint host CPU IDs")
        self.work = Path(work)
        self.work.mkdir(mode=0o700)
        self.guests = {}
        self.nodes = []
        roles = {"metadata": ["m1", "m2", "m3"], "chunk": ["c1", "c2", "c3", "c4"],
                 "ops": ["o1"], "client": ["l1", "l2"]}
        nodes = [node for group in roles.values() for node in group]
        addresses = {node: f"{SUBNET}.{10 + index}" for index, node in enumerate(nodes)}
        self.inventory = inventory(addresses)
        (self.work / "inventory.json").write_text(json.dumps(self.inventory, indent=2) + "\n")
        self.processes = {p["id"]: p for p in self.inventory["processes"]}
        self.process_hosts = {}
        next_cpu = 0
        for role, group in roles.items():
            for node in group:
                processes = [p["id"] for p in self.inventory["processes"] if p["host"] == addresses[node]]
                self.process_hosts.update({pid: node for pid in processes})
                if role == "client":
                    # The clock-skew workload does not need dedicated client timing capacity.
                    # An exclusive performance topology must use distinct client CPU sets.
                    selected = cpus[next_cpu:next_cpu + 4]
                    if len(cpus) >= 23:
                        next_cpu += 4
                    memory, volume = 8192, 1
                else:
                    width = 1 if role == "ops" else 2
                    selected = cpus[next_cpu:next_cpu + width]
                    next_cpu += width
                    memory = 2048 if role == "ops" else 4096
                    volume = {"metadata": 4, "chunk": 8, "ops": 1}[role]
                peer = f"{SUBNET}.{109 + int(node[1:])}" if separate_peer_routes and role == "metadata" else None
                self.guests[node] = Guest(self.work, machine, node, BRIDGE, addresses[node] + "/24",
                                          selected, memory, volume << 30,
                                          role="client" if role == "client" else "sut", peer=peer)
                info = dict(id=node, role=role, cpus=selected, memory_bytes=memory << 20, processes=processes)
                if role == "chunk":
                    info["volume_bytes"] = volume << 30
                self.nodes.append(info)

    @staticmethod
    def create_bridge():
        isolated_bridge(BRIDGE, f"{SUBNET}.1/24")

    def launch(self, process):
        guest = self.guests[self.process_hosts[process]]
        return guest.request("start", process=process,
                             argv=["./deploy.sh", "--inventory", "/run/inventory.json", "--process", process])

    def ready(self):
        deadline = time.monotonic() + 180  # watchdog; an incomplete plan is inconclusive
        pending = set(self.processes)
        while time.monotonic() < deadline and pending:
            for process in tuple(pending):
                row = self.processes[process]
                try:
                    with OPENER.open(f"http://{row['host']}:{row['http_port']}/healthz", timeout=0.15) as response:
                        if response.status == 200:
                            pending.remove(process)
                except (OSError, HTTPException):
                    pass
            if pending:
                time.sleep(0.05)
        if pending:
            details = {}
            for process in sorted(pending):
                row = self.processes[process]
                guest = self.guests[self.process_hosts[process]]
                state = guest.request("status", process=process)
                state.update(guest.request("log", process=process))
                try:
                    with OPENER.open(f"http://{row['host']}:{row['http_port']}/status", timeout=0.25) as response:
                        state["http_status"] = response.read().decode("utf-8", "replace")
                except (OSError, HTTPException) as error:
                    state["http_error"] = str(error)
                details[process] = state
            raise RuntimeError(f"unready processes: {details}")

    def start(self):
        with ThreadPoolExecutor(max_workers=len(self.guests)) as pool:
            list(pool.map(first_boot, self.guests.values()))
        for guest in self.guests.values():
            if guest.role == "sut":
                guest.request("inventory", inventory=self.inventory)
        with ThreadPoolExecutor(max_workers=len(self.guests)) as pool:
            started = dict(zip(self.processes, pool.map(self.launch, self.processes)))
        (self.work / "processes.json").write_text(json.dumps(started, indent=2) + "\n")
        self.ready()

    def close(self):
        for guest in self.guests.values():
            guest.close()

    def spec(self, rotate):
        p = self.inventory["processes"]
        meta = [f"{row['host']}:{row['port']}" for row in p if row["role"] == "meta"]
        meta = meta[rotate % len(meta):] + meta[:rotate % len(meta)]
        chunks = [f"{row['id']}@{row['host']}:{row['port']}" for row in p if row["role"] == "chunk"]
        return f"meta={','.join(meta)};chunk={','.join(chunks)};deadline_ms=10000;lease_ms=10000"

    def client(self, host, name, rotate, kind="py"):
        guest = self.guests[host]
        guest.request("testee", process=name, kind=kind, spec=self.spec(rotate) + f";client={name}")
        return guest
