"""Write the observations of a compliant run for the reducer tests. No Docker or training."""
import json
import struct

from ack_check import ROLES
from compact_plan import case_matrix, invalid_matrix, stop_case
from score import NANO, expected_padding

STEP = NANO // 10
NODES = ("controller", "io", "worker-0", "worker-1", "worker-2", "worker-3")


def hexes(step, rank):
    return dict(loss_hex=struct.pack("<f", step).hex(), loss_global_hex=struct.pack("<f", step + .5).hex(),
                lr_hex=struct.pack("<d", .1).hex(), sample_digest=f"s{step}-{rank}", param_sha256=f"p{step}")


def rank_state(step, rank):
    return {"model": f"m{step}", "optimizer": f"o{step}", "extra": f"e{step}-{rank}"}


def evaluated(step, steps):
    return (step + 1) % (50 if steps in (220, 600) else 10) == 0 or step + 1 == steps


def replay(steps):
    return {"runtime": {"python": "x"}, "gradient_bytes": 1, "final_param_sha256": f"p{steps-1}", "steps": [
        {"ranks": [{**hexes(step, rank), "rank_state": rank_state(step, rank)} for rank in range(4)],
         **({"evaluation": {"loss_hex": struct.pack("<f", step).hex(), "sample_digest": "eval"}}
            if evaluated(step, steps) else {})} for step in range(steps)]}


def cohorts(case):
    """(attempt, restored step, last step, uncommitted steps) for each cohort of the case."""
    last, kind = case["job"]["max_steps"] - 1, case["kind"]
    if case["role"] != "sut" or kind not in {"mixed", "corrupt", "cleanup_race", "io_fail", "cancel"} | {
            "kill_snapshot", "kill_write", "kill_publish", "kill_after"}:
        return [("a", None, last, ())]
    if kind == "mixed":
        return [("a", None, 43, ()), ("b", 39, 163, ()), ("c", 159, last, ())]
    if kind in {"io_fail", "cancel"}:
        return [("a", None, 16, (15,))]
    if kind == "kill_after":
        return [("a", None, 15, ()), ("b", 15, last, ())]
    return [("a", None, 18 if kind == "corrupt" else 16, () if kind == "corrupt" else (15,)), ("b", 7, last, ())]


class Run:
    def __init__(self, case):
        self.case, self.job, self.clock = case, case["job"], NANO
        self.steps, self.kind = self.job["max_steps"], case["kind"]
        self.host, self.blob, self.audit, self.commits, self.fsyncs = [], [], [], [], []
        self.metrics, self.inode, self.pid = {}, 100, 1000

    def tick(self, amount=1000):
        self.clock += amount
        return self.clock

    def event(self, rank, attempt, event, **fields):
        self.audit.append({"op": "audit", "at_ns": self.tick(), "record": {
            "event": event, "attempt_id": attempt, "job_id": "job", "rank": rank, **fields}})

    def phase(self, phase, attempt, step, node="io", pid=50, **fields):
        self.host.append({"op": "phase", "at_ns": self.tick(), "role": node, "pid": pid,
                          "detail": {"phase": phase, "attempt": attempt, "step": step, "job": "job", **fields}})

    def commit(self, attempt, step):
        sizes = {name: 4 << 20 if name == "padding.bin" else 1000 for name in ROLES}
        self.host.append({"op": "reservation_bound", "at_ns": self.tick(), "upper_bytes": 1 << 20, "detail": {
            "attempt": attempt, "step": step, "ranks": {str(rank): sizes for rank in range(4)}}})
        files, manifest = [], []
        for rank in range(4):
            for name, role in ROLES.items():
                self.inode += 1
                path, state = f"rank-{rank}/{name}", rank_state(step, rank)
                digest = expected_padding(self.job["seed"], rank) if role == "padding" else f"{role}-{step}-{rank}"
                self.phase("local_shard_open", attempt, step, rank=rank, role=name, expected_bytes=sizes[name])
                self.fsyncs.append({"attempt": attempt, "step": step, "rank": rank, "role": name, "inode": self.inode})
                self.blob.append({"op": "put_complete", "at_ns": self.tick(), "key": f"job/{step}/{path}", "status": 201,
                                  "transfer": str(self.inode), "bytes": sizes[name], "sha256": digest})
                files.append({"path": path, "rank": rank, "role": role, "local_sha256": digest, "remote_sha256": digest,
                              "manifest_sha256": digest, "local_bytes": sizes[name], "remote_bytes": sizes[name],
                              "manifest_bytes": sizes[name], "local_inode": self.inode, "state_sha256": state.get(role)})
                manifest.append({"path": path, "rank": rank, "role": role, "pad_offset": rank * (4 << 20)})
        self.blob.append({"op": "put_complete", "at_ns": self.tick(), "key": f"job/{step}/manifest.json",
                          "status": 201, "transfer": "manifest", "sha256": f"manifest-{step}-{attempt}"})
        self.host.append({"op": "occupancy", "at_ns": self.tick(), "storage_bytes": 1 << 20})
        self.commits.append({"step": step, "attempt": attempt, "job": "job", "at_ns": self.tick(), "files": files,
                             "local_manifest_sha256": f"manifest-{step}-{attempt}",
                             "remote_manifest_sha256": f"manifest-{step}-{attempt}",
                             "manifest": {"format": "s3-sharded-v1", "job_id": "job", "attempt_id": attempt,
                                          "step": step, "world_size": 4, "pad_bytes": 16 << 20, "files": manifest}})

    def cohort(self, attempt, resume, last, uncommitted):
        self.pid += 10
        self.blob.append({"op": "epoch_grant", "at_ns": self.tick(), "job": "job", "attempt": attempt, "epoch": 1})
        for rank in range(4):
            if resume is not None:
                self.phase("after_first_state_read", attempt, resume, f"worker-{rank}", self.pid + rank, rank=rank)
        for rank in range(4):
            self.event(rank, attempt, "process_start", resumed_from_step=resume, backend="gloo", threads=1,
                       runtime={"python": "x"}, pad_sha256="pad")
        interval = self.job["checkpoint"]["interval_steps"]
        for step in range(0 if resume is None else resume + 1, last + 1):
            for rank in range(4):
                self.event(rank, attempt, "step_begin", step=step)
            self.tick(STEP)
            metrics = {"loss_rank": float(step), "loss_global": step + .5, "lr": .1}
            if evaluated(step, self.steps):
                self.event(0, attempt, "eval_end", step=step, loss_hex=struct.pack("<f", step).hex(), sample_digest="eval")
                metrics["eval_loss"] = float(step)
            for rank in range(4):
                self.event(rank, attempt, "step_end", step=step, **hexes(step, rank))
            self.metrics[str(step)] = metrics
            if (step + 1) % interval == 0 or step + 1 == self.steps:
                for rank in range(4):
                    self.event(rank, attempt, "checkpoint_ready", step=step, state_digest=rank_state(step, rank), pad_sha256="pad")
                if step not in uncommitted and self.case["role"] == "sut":
                    self.commit(attempt, step)
        if last + 1 == self.steps:
            for rank in range(4):
                self.event(rank, attempt, "process_end", next_step=last + 1, pad_sha256="pad")

    def faults(self, cohort, attempt):
        """Faults of the case, delivered at the end of the cohort they interrupt."""
        kills = 0
        for plan in self.case["faults"]:
            kind = plan["kind"]
            if kind == "SIGKILL":
                number, kills = kills, kills + 1
                if number != cohort:
                    continue
                self.host.append({"op": "signal", "at_ns": self.tick(), "rank": plan["rank"], "signal": 9,
                                  "pid": self.pid, "attempt": attempt})
                self.host.append({"op": "pidfd_exit", "at_ns": self.tick(), "pid": self.pid, "observed": True})
                if plan["rank"] is None:
                    self.phase("shard_fsync", attempt, 15, pid=51)
            elif cohort:
                continue
            elif kind == "blob_503":
                self.blob += [{"op": "put_complete", "at_ns": self.tick(), "status": 503, "bytes": count} for count in (0, 9)]
                self.blob.append({"op": "fault_release", "at_ns": self.tick()})
            elif kind == "ENOSPC":
                self.host.append({"op": "rejected_write", "at_ns": self.tick(), "errno": 28})
            elif kind == "corrupt":
                self.host.append({"op": "corrupt_both_tiers", "at_ns": self.tick(), "key": "job/15/rank-0/padding.bin"})
            elif kind == "cancel":
                self.host.append({"op": "fault", "at_ns": self.tick(), "requested": plan, "received": {}})
            elif kind == "manifest_ack":
                self.host.append({"op": "ack_cut", "at_ns": self.tick()})
                self.blob.append({"op": "manifest_release", "at_ns": self.tick()})
            else:
                self.host.append({"op": "fault_release", "at_ns": self.tick(), "requested": plan, "received": {},
                                  "pinned_before": [1], "pinned_after": [1]})

    def reply(self, endpoint, status, value, body=None):
        self.host.append({"op": "http", "at_ns": self.tick(), "role": "controller", "endpoint": endpoint,
                          "status": status, "reply": value, "body": body})

    def write(self, folder):
        case, state = self.case, self.case["expected_terminal"]
        accepted = {"id": "job", "state": "QUEUED", "spec": self.job}
        for role in NODES:
            self.host += [{"op": "container", "role": role, "address": f"10.0.0.{NODES.index(role)}"},
                          *({"op": "deploy", "role": role, "action": action, "exit": 0, "duration_ns": NANO}
                            for action in ("start", "stop")),
                          {"op": "stop_cgroup", "role": role, "pids": ["1"]}]
        self.host += [{"op": "remove", "exit": 0}, {"op": "network_remove", "exit": 0}]
        if self.kind == "cancel":
            self.host.append({"op": "cli", "action": "submit", "exit": 0, "stdout": json.dumps(accepted)})
        else:
            self.reply("/api/v1/jobs", 201, accepted, self.job)
        for index, row in enumerate(cohorts(case) if self.kind != "stop_running" else [("a", None, 3, ())]):
            self.cohort(*row)
            self.faults(index, row[0])
        end = self.tick(NANO)
        kept = sorted({row["step"] for row in self.commits})[-self.job["checkpoint"]["keep_last"]:]
        self.reply("/api/v1/jobs/job/checkpoints", 200, {"job_id": "job", "steps": kept})
        kinds = ["submitted", "attempt_started", state.lower()]
        events = [{"type": kind, "detail": None, "at_unix_ns": 1} for kind in kinds]
        if self.kind == "corrupt":
            events.append({"type": "checkpoint_rejected", "detail": {"step": 15, "reason": "hash"}, "at_unix_ns": 1})
        inventory = {"local": [f"{step}/manifest.json" for step in kept], "remote": [f"job/{step}/manifest.json" for step in kept],
                     "stage": [], "uploads": [], "abandoned": []}
        final = {"local": "f", "remote": "f", "tensor": f"p{self.steps-1}"}
        generations = {row["step"]: row for row in self.commits}
        retained = {str(step): {**{f["path"]: [f["local_sha256"], f["remote_sha256"]] for f in generations[step]["files"]},
                                "manifest.json": [generations[step]["local_manifest_sha256"]] * 2} for step in kept}
        status = [{"ready": True, "node_id": role, "role": role.split("-")[0], "api_url": None, "runner_pid": 7, "pids": [7]}
                  for role in NODES]
        observed = {
            "case": case, "provisioned": True, "failures": {}, "audit_rejected": [], "observed_faults": case["faults"],
            "commits": self.commits, "shard_fsyncs": self.fsyncs}
        if self.kind == "stop_running":
            observed["training"] = True
        else:
            terminal = {"id": "job", "attempt_id": "a", "state": state, "spec": self.job, "metrics": self.metrics, "events": events}
            routes = {role + route: [200, {"ok": True}] for role in ("controller", "worker-0") for route in ("/healthz", "/readyz")}
            observed.update(
                terminal=terminal, submitted_ns=1, terminal_ns=end, processing={"all_stopped": True}, final=final,
                restart_final=final, stopped_status={"ready": False}, retained=retained, retained_integrity=retained,
                inventory_0={**inventory, "at_ns": end}, inventory_2={**inventory, "at_ns": end + 7*NANO},
                shutdown_inventory=inventory, catalog=[200, {"job_id": "job", "steps": kept}], events=[200, events],
                cli_pairs={"metrics": {"api": [200, self.metrics], "cli": self.metrics}},
                repeated_cancel=[{"accepted": True}, "CANCELLED"],
                route_probes={**routes, "unknown": [404, {"error": "not_found"}], "unknown_cli_exit": 1},
                invalid_probes=[{"id": row["id"], "reply": [400, {"error": "invalid_job"}]} for row in invalid_matrix()],
                deploy_health={"roles": NODES, "samples": [status] * 6, "live_pids": [[1, 7]] * 6})
        row = {"current": 1000, "peak": 1000, "events": {"oom": 0}, "cpu": {"usage_usec": 1}}
        samples = [{"op": "sample", "at_ns": at, "storage_bytes": 1 << 20, "memory": dict.fromkeys(NODES, row)}
                   for at in range(NANO, end + NANO, STEP)]
        folder.mkdir(parents=True)
        (folder / "case.json").write_text(json.dumps(observed))
        for name, rows in (("host", self.host), ("blob", self.blob), ("audit", self.audit), ("samples", samples)):
            (folder / f"{name}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
        capture = struct.pack("<IHHiiII", 0xa1b2c3d4, 2, 4, 0, 0, 64, 1)
        for rank in range(4):
            frame = bytes(12) + b"\x08\x00\x45\x00" + struct.pack(">H", 60000) + bytes(5) + b"\x06" + bytes(2)
            frame += bytes([10, 0, 0, NODES.index(f"worker-{rank}"), 10, 0, 0, 9]) + bytes(12) + b"\x50" + bytes(7)
            capture += struct.pack("<IIII", 0, 0, len(frame), 60014) + frame
        (folder / "wire.pcap").write_bytes(capture)


def write_run(out):
    (out / "oracle").mkdir()
    for steps in (44, 220, 600):
        text = json.dumps(replay(steps))
        for seed in (31, 73, 127):
            (out / "oracle" / f"{seed}-{steps}.json").write_text(text)
    for case in [*case_matrix(), stop_case()]:
        Run(case).write(out / "cases" / case["id"])
    (out / "build.log").write_text("built\n")
    (out / "deliverables.json").write_text(json.dumps(
        {"altered_contracts": [], "forbidden_imports": [], "deliverables": []}))
