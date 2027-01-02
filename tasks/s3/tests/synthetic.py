"""Write the observations of a compliant run for the reducer tests. No Docker or training."""
import json
import struct

from ack_check import ROLES
from compact_plan import case_matrix, invalid_matrix, stop_case
from score import NANO, Record, expected_padding

STEP = NANO // 10
# The manifest upload that the store holds in an ACK case.
HELD = {"transfer": "held", "epoch": 1}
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
    last = case["job"]["max_steps"] - 1
    lost, ended = [("a", None, 16, (15,)), ("b", 7, last, ())], [("a", None, 16, (15,))]
    interrupted = {
        "mixed": [("a", None, 43, ()), ("b", 39, 163, ()), ("c", 159, last, ())],
        "kill_snapshot": [("a", None, 8, (7,)), ("b", None, last, ())],
        "kill_write": lost, "kill_publish": lost, "cleanup_race": lost,
        "kill_after": [("a", None, 15, ()), ("b", 15, last, ())],
        "corrupt": [("a", None, 18, ()), ("b", 7, last, ())],
        "repair": [("a", None, 18, ()), ("b", 15, last, ())],
        "io_fail": ended, "cancel": ended, "ack_cancel": ended}
    whole = [("a", None, last, ())]
    return interrupted.get(case["kind"], whole) if case["role"] == "sut" else whole


class Run:
    def __init__(self, case):
        self.case, self.job, self.clock = case, case["job"], NANO
        self.steps, self.kind = self.job["max_steps"], case["kind"]
        self.host, self.blob, self.audit, self.commits, self.fsyncs = [], [], [], [], []
        self.peers = []
        self.metrics, self.inode, self.pid, self.epoch = {}, 100, 1000, 0
        # Commits by step until they are erased, and the generations with a reader now or later.
        self.live = {}
        self.pinned = {plan["trigger_step"] for plan in case["faults"] if plan["kind"] == "reader"}

    def tick(self, amount=1000):
        self.clock += amount
        return self.clock

    def event(self, rank, attempt, event, **fields):
        peer = {"pid": self.pid + rank, "start_ticks": self.pid}
        if event == "process_start":
            self.peers.append({**peer, "exited": True})
        self.audit.append({"op": "audit", "at_ns": self.tick(), **peer, "record": {
            "event": event, "attempt_id": attempt, "job_id": "job", "rank": rank, **fields}})

    def phase(self, phase, attempt, step, node="io", pid=50, **fields):
        self.host.append({"op": "phase", "at_ns": self.tick(), "role": node, "pid": pid,
                          "detail": {"phase": phase, "attempt": attempt, "step": step, "job": "job", **fields}})

    def grant(self, attempt):
        self.epoch += 1
        self.blob.append({"op": "epoch_grant", "at_ns": self.tick(), "job": "job", "attempt": attempt,
                          "epoch": self.epoch})

    def identities(self, step):
        """Local inode and digest, and remote version and digest, of each file of a generation."""
        return {path: [inode, local, f"{step}/{path}", remote]
                for path, (inode, local, remote) in Record.committed_files(self.live[step]).items()}

    def erase(self, step):
        self.blob += [{"op": "delete", "at_ns": self.tick(), "key": f"job/{step}/{path}", "old_version": "x"}
                      for path in self.identities(step)]
        del self.live[step]

    def retain(self):
        """Erase what neither the retention rule nor a reader keeps."""
        newest = sorted(self.live)[-self.job["checkpoint"]["keep_last"]:]
        for step in sorted(set(self.live) - set(newest) - self.pinned):
            self.erase(step)

    def close_readers(self, event, step):
        for plan in self.case["faults"]:
            if plan["kind"] == "reader" and (plan["release"], plan["release_step"]) == (event, step):
                self.host.append({"op": "reader_release", "at_ns": self.tick(), "requested": plan, "reached": True,
                                  "files": self.identities(plan["trigger_step"])})
                self.pinned.remove(plan["trigger_step"])
                self.retain()

    def commit(self, attempt, step):
        sizes = {name: 4 << 20 if name == "padding.bin" else 1000 for name in ROLES}
        self.host.append({"op": "reservation_bound", "at_ns": self.tick(), "upper_bytes": 1 << 20, "detail": {
            "attempt": attempt, "step": step, "ranks": {str(rank): sizes for rank in range(4)}}})
        if any(f["kind"] == "blob_503" and f["trigger_step"] == step for f in self.case["faults"]):
            upload = {"key": f"job/{step}/rank-0/extra.json", "transfer": "cut", "epoch": self.epoch}
            self.blob += [{"op": "first_shard_put", "at_ns": self.tick(), **upload},
                          {"op": "put_complete", "at_ns": self.tick(), "status": 503, "bytes": 9, **upload},
                          {"op": "put_complete", "at_ns": self.tick(), "status": 503, "bytes": 0,
                           **upload, "transfer": "refused"},
                          {"op": "fault_release", "at_ns": self.tick()}]
        files, manifest = [], []
        for rank in range(4):
            for name, role in ROLES.items():
                self.inode += 1
                path, state = f"rank-{rank}/{name}", rank_state(step, rank)
                digest = expected_padding(self.job["seed"], rank) if role == "padding" else f"{role}-{step}-{rank}"
                self.phase("local_shard_open", attempt, step, rank=rank, role=name, path=path, expected_bytes=sizes[name])
                self.fsyncs.append({"attempt": attempt, "step": step, "rank": rank, "role": name, "inode": self.inode,
                                    "path": path, "bytes": sizes[name], "at_ns": self.tick()})
                self.blob.append({"op": "put_complete", "at_ns": self.tick(), "key": f"job/{step}/{path}", "status": 201,
                                  "transfer": str(self.inode), "epoch": self.epoch, "bytes": sizes[name], "sha256": digest,
                                  "version": f"{step}/{path}"})
                files.append({"path": path, "rank": rank, "role": role, "local_sha256": digest, "remote_sha256": digest,
                              "manifest_sha256": digest, "local_bytes": sizes[name], "remote_bytes": sizes[name],
                              "manifest_bytes": sizes[name], "local_inode": self.inode, "state_sha256": state.get(role)})
                manifest.append({"path": path, "rank": rank, "role": role, "pad_offset": rank * (4 << 20)})
        upload = {"key": f"job/{step}/manifest.json", "epoch": self.epoch, "transfer": f"m-{step}-{attempt}"}
        self.blob.append({"op": "put_start", "at_ns": self.tick(), "size": 1024, **upload})
        self.blob.append({"op": "put_complete", "at_ns": self.tick(), **upload,
                          "status": 201, "bytes": 1024, "sha256": f"manifest-{step}-{attempt}",
                          "version": f"{step}/manifest.json"})
        self.host.append({"op": "occupancy", "at_ns": self.tick(), "storage_bytes": 1 << 20})
        self.inode += 1
        self.live[step] = {"step": step, "attempt": attempt, "job": "job", "at_ns": self.tick(), "files": files,
                           "manifest_inode": self.inode,
                           "local_manifest_sha256": f"manifest-{step}-{attempt}",
                           "remote_manifest_sha256": f"manifest-{step}-{attempt}",
                           "manifest": {"format": "s3-sharded-v1", "job_id": "job", "attempt_id": attempt,
                                        "step": step, "world_size": 4, "pad_bytes": 16 << 20, "files": manifest}}
        self.commits.append(self.live[step])
        self.retain()
        self.reply("/api/v1/jobs/job/checkpoints", 200, {"job_id": "job", "steps": sorted(self.live)})
        self.close_readers("commit", step)

    def cohort(self, attempt, resume, last, uncommitted):
        self.pid += 10
        self.grant(attempt)
        for rank in range(4):
            if resume is not None:
                self.phase("after_first_state_read", attempt, resume, f"worker-{rank}", self.pid + rank, rank=rank)
        if self.kind == "repair" and resume is not None:
            files, plan = self.identities(resume), self.case["faults"][0]
            files[plan["local_file"]][0] = files[plan["remote_file"]][2] = "rebuilt"
            self.host.append({"op": "repair_read", "at_ns": self.tick(), "attempt": attempt, "step": resume,
                              "files": files})
        for rank in range(4):
            self.event(rank, attempt, "process_start", resumed_from_step=resume, backend="gloo", threads=1,
                       runtime={"python": "x"}, pad_sha256="pad")
        interval, pending = self.job["checkpoint"]["interval_steps"], None
        for step in range(0 if resume is None else resume + 1, last + 1):
            for rank in range(4):
                self.event(rank, attempt, "step_begin", step=step)
            # The writer works behind the next step. No quota of the matrix holds more than three generations.
            if pending is not None and len(self.live) < 3:
                self.commit(attempt, pending)
                pending = None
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
                    pending = step
            self.close_readers("step_end", step)
        if pending is not None:
            self.commit(attempt, pending)
        if last + 1 == self.steps:
            self.blob.append({"op": "put_complete", "at_ns": self.tick(), "key": "job/final.safetensors",
                              "status": 201, "sha256": "f", "epoch": self.epoch})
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
                continue
            elif kind == "ENOSPC":
                self.host.append({"op": "rejected_write", "at_ns": self.tick(), "errno": 28})
            elif kind == "corrupt":
                self.host.append({"op": "corrupt_both_tiers", "at_ns": self.tick(), "key": "job/15/rank-0/padding.bin"})
                self.erase(15)
            elif kind == "damage":
                files = self.identities(plan["checkpoint_step"])
                files[plan["local_file"]][1] = files[plan["remote_file"]][3] = "damaged"
                self.host.append({"op": "damage_one_copy", "at_ns": self.tick(), "files": files})
            elif kind == "cancel":
                self.host.append({"op": "fault", "at_ns": self.tick(), "requested": plan, "received": {}})
            elif kind == "manifest_ack":
                self.blob.append({"op": "put_start", "at_ns": self.tick(), "key": "job/15/manifest.json", "size": 4,
                                  **HELD})
                self.host.append({"op": "ack_cut", "at_ns": self.tick(), "attempt": attempt, "received_sha256": "x",
                                  **HELD})
                if plan.get("cancel_job"):
                    self.host += [{"op": "signal", "at_ns": self.tick(), "rank": None, "signal": 9, "pid": 50,
                                   "attempt": attempt},
                                  {"op": "pidfd_exit", "at_ns": self.tick(), "pid": 50, "observed": True}]
                else:
                    self.blob.append({"op": "manifest_release", "at_ns": self.tick()})
            elif kind == "reader":
                continue
            else:
                self.host.append({"op": "fault_release", "at_ns": self.tick(), "requested": plan, "received": {},
                                  "pinned_before": [1], "pinned_after": [1]})

    def reply(self, endpoint, status, value, body=None):
        self.host.append({"op": "http", "started_ns": self.tick(), "at_ns": self.tick(), "role": "controller",
                          "endpoint": endpoint, "status": status, "reply": value, "body": body})

    def write(self, folder):
        case, state = self.case, self.case["expected_terminal"]
        accepted = {"id": "job", "state": "QUEUED", "spec": self.job}
        for role in NODES:
            self.host += [{"op": "container", "role": role, "address": f"10.0.0.{NODES.index(role)}"},
                          *({"op": "deploy", "role": role, "action": action, "exit": 0, "duration_ns": NANO}
                            for action in ("start", "stop")),
                          {"op": "stop_cgroup", "role": role, "pids": ["1"]}]
        if self.kind == "cancel":
            self.host.append({"op": "cli", "action": "submit", "exit": 0, "stdout": json.dumps(accepted)})
        else:
            self.reply("/api/v1/jobs", 201, accepted, self.job)
        for index, row in enumerate(cohorts(case) if self.kind != "stop_running" else [("a", None, 3, ())]):
            self.cohort(*row)
            self.faults(index, row[0])
        if state != "COMPLETED":
            self.grant("job-end")
        end = self.tick(NANO)
        self.close_readers("terminal", None)
        if self.kind == "ack_cancel":
            self.blob += [{"op": "manifest_release", "at_ns": self.tick(), "transfer": HELD["transfer"]},
                          {"op": "put_complete", "at_ns": self.tick(), "key": "job/15/manifest.json", "status": 409,
                           "bytes": 4, "sha256": "x", **HELD}]
        kept = sorted({row["step"] for row in self.commits})[-self.job["checkpoint"]["keep_last"]:]
        self.reply("/api/v1/jobs/job/checkpoints", 200, {"job_id": "job", "steps": kept})
        kinds = ["submitted", "attempt_started", state.lower()]
        events = [{"type": kind, "detail": None, "at_unix_ns": 1} for kind in kinds]
        if self.kind == "corrupt":
            events.append({"type": "checkpoint_rejected", "detail": {"step": 15, "reason": "hash"}, "at_unix_ns": 1})
        final = {"local": "f", "remote": "f", "tensor": f"p{self.steps-1}"}
        generations = {row["step"]: row for row in self.commits}
        retained = {str(step): {**{f["path"]: [f["local_sha256"], f["remote_sha256"]] for f in generations[step]["files"]},
                                "manifest.json": [generations[step]["local_manifest_sha256"]] * 2} for step in kept}
        local = [f"{step}/{path}" for step, files in retained.items() for path in files]
        inventory = {"local": local, "remote": ["job/" + path for path in local],
                     "stage": [], "uploads": [], "abandoned": []}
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
                completion={"response_ns": end, "peers": self.peers, "local": "f"},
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
