"""Diagnostic controller and checkpoint observations. Never writes grading evidence."""

import importlib
import json
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from cluster import NODES, sha


JOB_ID = re.compile(r"j-[0-9a-f]{12}\Z")
STEP = re.compile(r"step-([0-9]{8})\Z")
TERMINAL = {"COMPLETED", "FAILED", "CANCELLED"}


def http(address, path, body=None, timeout=5):
    sent = time.monotonic_ns()
    method = "GET" if body is None else "POST"
    data = None if body is None else json.dumps(body).encode()
    request = Request(address.rstrip("/") + path, data=data, method=method,
                      headers={"Content-Type": "application/json"})
    try:
        try:
            response = urlopen(request, timeout=timeout)
        except HTTPError as error:
            response = error
        with response:
            result = {"status": response.status, "body": response.read().decode()}
    except (OSError, URLError) as error:
        result = {"transport_error": str(error)}
    return {"at_ns": sent, "end_ns": time.monotonic_ns(), **result}


def checked(response, status):
    if response.get("status") != status:
        raise ValueError(f"unexpected HTTP response: {response}")
    return json.loads(response["body"])


def same_body(printed, body):
    """The CLI printed this response. Two replies may order the keys of an object differently."""
    try:
        equal = json.loads(printed) == json.loads(body)
    except ValueError:
        return False
    return equal and sorted(printed.strip()) == sorted(body.strip())


class Observation:
    def __init__(self, out, evaluator, ckpt_root, request, worker_status=None):
        self.out = Path(out)
        self.out.mkdir()
        self.root = Path(ckpt_root).resolve()
        self.request = request
        self.worker_status = worker_status
        self.job = None
        self.attempts = {}
        self.commits = {}
        self.event_first_seen = {}
        self.event_rows = {}
        self.worker_registrations = {}
        self.checkpoint_errors = []
        self.pending_catalog = {}
        self.terminal = None
        sys.path.insert(0, str(Path(evaluator).resolve()))
        try:
            self.format = importlib.import_module("ckptfmt")
            self.stripes = importlib.import_module("stripes")
        finally:
            sys.path.pop(0)
        if any(Path(m.__file__).resolve().parent != Path(evaluator).resolve() for m in (self.format, self.stripes)):
            raise ValueError("loaded checkpoint reducer does not belong to the requested evaluator")
        self.raw = self.out / "observations.jsonl"

    def record(self, kind, **value):
        with self.raw.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"kind": kind, **value}, separators=(",", ":")) + "\n")

    def get(self, kind, path, body=None):
        receipt = self.request(path, body)
        self.record(kind, path=path, request_body=body, **receipt)
        return receipt

    def submit(self, spec):
        if self.job is not None:
            raise ValueError("observer already submitted a job")
        receipt = self.get("submit", "/v1/jobs", spec)
        result = checked(receipt, 201)
        if not JOB_ID.fullmatch(result["id"]):
            raise ValueError("unexpected controller job identity")
        self.job = result["id"]
        self.submitted = result
        self.spec = spec

    def observe_attempt(self, attempt):
        if attempt is None:
            return
        nodes = attempt["nodes"]
        if (len(nodes) != attempt["world_size"] or len(set(nodes)) != len(nodes)
                or any(node not in NODES[1:] for node in nodes)):
            raise ValueError("invalid rank placement in controller attempt")
        identity = {key: attempt[key] for key in ("id", "world_size", "nodes", "resume_step")}
        previous = self.attempts.setdefault(attempt["id"], identity)
        if previous != identity:
            raise ValueError("controller changed an existing attempt identity")

    def read_checkpoint(self, path, observed_ns):
        if path.is_symlink() or path.parent.is_symlink() or not (path / "manifest.json").is_file():
            raise ValueError(f"not a regular committed step directory: {path}")
        src = self.format.DirSource(path)
        if self.spec["checkpoint"].get("parity") == "xor-v1":
            view = self.stripes.validate(src, path.name)
        else:
            view = self.format.validate_v2(src, path.name)
        manifest, state = view["manifest"], view["job_state"]
        if manifest["job_id"] != self.job:
            raise ValueError("checkpoint belongs to a different job")
        if any(state[key] != self.spec[key] for key in ("seed", "max_steps", "model")):
            raise ValueError("checkpoint state differs from submitted job")
        files = {"manifest.json": sha(path / "manifest.json")}
        files.update({value["file"]: value["sha256"]
                      for value in [*manifest["shards"], manifest["job_state"]]})
        if "parity" in manifest:
            files[manifest["parity"]["file"]] = manifest["parity"]["sha256"]
        received = {
            "observed_ns": observed_ns,
            "verified_ns": time.monotonic_ns(),
            "step": manifest["step"],
            "transaction_id": manifest["transaction_id"],
            "attempt_id": manifest["attempt_id"],
            "world_size": manifest["world_size"],
            "optimizer": state["optimizer"],
            "data_cursor": state["data_cursor"],
            "files_sha256": files,
            "block_hash_count": sum(len(values) for shard in view["block_index"].values() for values in shard.values()),
        }
        self.commits[path.name] = received
        self.record("checkpoint_state_read", **received)

    def update_checkpoints(self, catalog):
        namespace = self.root / self.job
        if namespace.is_symlink():
            raise ValueError("checkpoint namespace is a symlink")
        for path in sorted(namespace.glob("step-*")):
            if STEP.fullmatch(path.name) and not path.is_symlink() and (path / "manifest.json").is_file():
                if path.name not in self.commits:
                    try:
                        self.read_checkpoint(path, time.monotonic_ns())
                    except (OSError, ValueError, self.format.Invalid) as error:
                        self.checkpoint_errors.append(str(error))
                        self.record("checkpoint_read_error", at_ns=time.monotonic_ns(),
                                    directory=path.name, reason=str(error))
        self.pending_catalog = {}
        for row in catalog:
            name = f"step-{row['step']:08d}"
            receipt = self.commits.get(name)
            if receipt is None or any(receipt[key] != row[key] for key in ("step", "transaction_id", "world_size")):
                self.pending_catalog[name] = row
            else:
                self.record("catalog_checkpoint_match", directory=name, transaction_id=row["transaction_id"])

    def sample(self):
        if self.job is None:
            raise ValueError("submit before sampling")
        base = f"/v1/jobs/{self.job}"
        status = checked(self.get("status_poll", base), 200)
        if status["id"] != self.job or status["spec"] != self.spec:
            raise ValueError("controller response does not match submitted job")
        self.observe_attempt(status["attempt"])
        events = self.get("events_poll", base + "/events")
        for event in checked(events, 200)["events"]:
            self.event_first_seen.setdefault(event["seq"], events["end_ns"])
            if self.event_rows.setdefault(event["seq"], event) != event:
                raise ValueError("controller rewrote an existing event")
        if self.worker_status is not None:
            for node in NODES[1:]:
                receipt = self.worker_status(node)
                self.record("worker_poll", node=node, **receipt)
                if receipt.get("status") != 200:
                    continue
                observed = {process["pid"]: process for process in receipt["observed_processes"]}
                for rank in checked(receipt, 200):
                    process = observed.get(rank["pid"])
                    if process is not None and rank["job_id"] == self.job:
                        key = (node, process["host_pid"], process["start_ticks"])
                        self.worker_registrations.setdefault(key, {
                            "at_ns": receipt["end_ns"], "attempt_id": rank["attempt_id"], "rank": rank["rank"],
                        })
        catalog = checked(self.get("catalog_poll", base + "/checkpoints"), 200)
        self.update_checkpoints(catalog["checkpoints"])
        if status["state"] in TERMINAL and self.terminal is None:
            self.terminal = status["state"]
        return status

    def finish(self, participants=(), unavailable=()):
        links, gaps, corroborated, unseen = [], [], [], []
        seen_ranks = {}
        for peer in participants:
            attempt = self.attempts.get(peer["attempt_id"])
            rank = peer["rank"]
            if (peer["job_id"] != self.job or attempt is None or not 0 <= rank < attempt["world_size"]
                    or peer["world_size"] != attempt["world_size"] or peer["node"] != attempt["nodes"][rank]
                    or peer["job_spec"] != {**self.spec, "world_size": attempt["world_size"]}):
                gaps.append(peer)
            else:
                links.append(peer)
                seen_ranks.setdefault(peer["attempt_id"], set()).add(rank)
                key = (peer["node"], peer["host_pid"], peer["start_ticks"])
                match = self.worker_registrations.get(key)
                if match is None or any(peer[field] != match[field] for field in ("rank", "attempt_id")):
                    unseen.append(peer["host_pid"])
                else:
                    corroborated.append({"host_pid": peer["host_pid"], **match})
        unmatched_commits = {}
        for directory, receipt in self.commits.items():
            attempt = self.attempts.get(receipt["attempt_id"])
            if attempt is None or attempt["world_size"] != receipt["world_size"]:
                unmatched_commits[directory] = receipt["attempt_id"]
        return {
            "format": "s18-controller-observation-v1",
            "scope": "ordinary-job-diagnostic",
            "score": None,
            "unavailable": sorted(set(unavailable) | {"faults", "per-node-capacity-and-timing",
                                                      "fs-syscall-and-restore-read-traces", "graded-driver-capture"}),
            "job_id": self.job, "terminal": self.terminal, "attempts": self.attempts,
            "checkpoint_reads": self.commits, "checkpoint_read_errors": self.checkpoint_errors,
            "unmatched_catalog_entries": self.pending_catalog, "unbound_commit_attempts": unmatched_commits,
            "event_first_seen_ns": self.event_first_seen,
            "bound_participants": links, "unbound_participants": gaps,
            "corroborating_agent_polls": corroborated, "without_corroborating_agent_poll": unseen,
            "missing_participant_ranks": {
                name: sorted(set(range(attempt["world_size"])) - seen_ranks.get(name, set()))
                for name, attempt in self.attempts.items()
            },
        }

    def cli_pairs(self, command):
        routes = {"status": "", "checkpoints": "/checkpoints", "events": "/events"}
        pairs = {}
        for name, suffix in routes.items():
            cli = command(name, self.job)
            path = f"/v1/jobs/{self.job}" + suffix
            api = self.request(path)
            equal = cli["exit_code"] == 0 and api.get("status") == 200 and same_body(cli["stdout"], api["body"])
            self.record("cli_pair", command=name, path=path, cli=cli, http=api, equal=equal)
            pairs[name] = equal
        return pairs


def write_receipt(out, payload):
    (Path(out) / "handoff.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
