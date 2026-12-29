"""Evaluator evidence bundle (x3-evidence-v1): integrity binding, artifact access and caching."""
from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path

from model import Blocked, Incomplete, InfraError, Violation, strict_json

HERE = Path(__file__).resolve().parent
IGNORED = {".git", "__pycache__", ".pytest_cache", "node_modules", "target", ".idd-build"}


def sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def source_digest(root: Path) -> str:
    """Digest of a source tree; ValueError for a link that is dangling or leads out of it and for a special file."""
    root = Path(root).resolve()
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if path.is_symlink():
            try:
                target = path.resolve(strict=True)
            except (OSError, RuntimeError):
                raise ValueError("dangling link in tree: " + relative.as_posix()) from None
            if not target.is_relative_to(root):
                raise ValueError("link out of the tree: " + relative.as_posix())
            content = hashlib.sha256(b"link " + os.fsencode(os.readlink(path))).digest()
        elif path.is_dir():
            continue
        elif path.is_file():
            content = bytes.fromhex(sha_file(path))
        else:
            raise ValueError("special file in tree: " + relative.as_posix())
        name = os.fsencode(relative.as_posix())
        digest.update(len(name).to_bytes(8, "little"))
        digest.update(name)
        digest.update(content)
    return digest.hexdigest()


def validate_schema(envelope: dict) -> None:
    """Raise for a malformed envelope. A malformed case only becomes unusable itself."""
    try:
        from jsonschema import Draft202012Validator
    except ImportError:
        raise Incomplete("jsonschema is not installed; evidence envelope cannot be validated") from None
    schema = json.loads((HERE / "evidence.schema.json").read_text())
    errors = sorted(Draft202012Validator(schema).iter_errors(envelope), key=lambda error: list(error.path))
    for error in errors:
        location = "/".join(str(part) for part in error.path)
        reason = "evidence envelope violates evidence.schema.json at %s: %s" % (location, error.message)
        if len(error.path) < 2 or error.path[0] != "cases":
            raise InfraError(reason)
        case = envelope["cases"][error.path[1]]
        if case["status"] != "infra_error":
            case.update(status="infra_error", reason=reason)


class Case:
    """One fresh-cluster case of one family and seed."""

    def __init__(self, evidence, key, data):
        self.evidence, self.key, self.data = evidence, key, data
        self.family, self.seed = data["family"], data["seed"]
        self._cache = {}

    def __getitem__(self, name):
        return self.data[name]

    def get(self, name, default=None):
        return self.data.get(name, default)

    def deployment_failed(self):
        timing = self.data.get("deploy", {})
        code = timing.get("up_exit_code")
        status = self.data.get("status")
        if status in ("completed", "partial") and code != 0:
            raise InfraError(f"{self.key}: completed case without a successful deployment")
        if status != "agent_fail" or code == 0:
            return False
        if type(code) is not int or not 1 <= code <= 255:
            raise InfraError(f"{self.key}: no valid deployment exit")
        proof = self.data.get("up_proof", {})
        records = {}
        for stage in ("preflight", "timing", "postflight"):
            ref = proof.get(stage, {})
            expected = f"cases/{self.family}-{self.seed}/capture/deploy-{stage}.json"
            if ref.get("path") != expected:
                raise InfraError(f"{self.key}: missing deployment {stage}")
            records[stage] = self.evidence.json(ref)
        before, after = records["preflight"], records["postflight"]
        if (records["timing"] != timing or not
                0 < before["at_ns"] <= timing["up_started_ns"] < timing["up_ended_ns"] <= after["at_ns"]):
            raise InfraError(f"{self.key}: inconsistent deployment timing")
        snapshot = before.get("api_authorization")
        if (not isinstance(snapshot, dict) or type(snapshot.get("denied")) is not int or snapshot["denied"] < 0
                or type(snapshot.get("process_started")) not in (int, float) or snapshot["process_started"] <= 0
                or snapshot != after.get("api_authorization")):
            raise InfraError(f"{self.key}: API authorization denials or uncertain API server continuity")
        from deploy_health import verify_rules
        for record in (before, after):
            try:
                verify_rules(record["authorization"])
            except (KeyError, RuntimeError, TypeError) as error:
                raise InfraError(f"{self.key}: deployment authorization unavailable: {error}") from error
            if (record.get("namespace") != "rlpost-sut" or record.get("api_ready") is not True
                    or record.get("ready_nodes") != 7):
                raise InfraError(f"{self.key}: unhealthy deployment environment")
        return True

    def require_completed(self):
        status = self.data.get("status")
        if self.deployment_failed():
            raise Blocked(f"{self.key}: deployment up exited {self.data['deploy']['up_exit_code']}")
        if status == "agent_fail":
            raise Violation("%s: submission failed on healthy infrastructure: %s" % (self.key, self.data.get("reason", "")))
        if status not in ("completed", "partial"):
            raise InfraError("%s: case not completed (%s)" % (self.key, self.data.get("reason", status)))

    def captured(self, name):
        """A field of the case, or Incomplete with the reason why the driver left it out."""
        if self.data.get(name) is None:
            reason = self.data.get("omitted", {}).get(name)
            raise Incomplete("%s: %s not collected%s" % (self.key, name, ": " + reason if reason else ""))
        return self.data[name]

    def jsonl(self, name):
        if name not in self._cache:
            self._cache[name] = self.evidence.jsonl(self.captured(name))
        return self._cache[name]

    def audit(self):
        """Collector records sorted by receive time; each is {at_ns,node,pod,pid,record}."""
        if "_audit" not in self._cache:
            records = sorted(self.jsonl("audit"), key=lambda r: (r["at_ns"], r["node"], r["pid"], r["record"]["seq"]))
            self._cache["_audit"] = records
        return self._cache["_audit"]

    def events(self, role=None, event=None, job_id=None):
        result = []
        for row in self.audit():
            record = row["record"]
            if role and record.get("role") != role:
                continue
            if event and record.get("event") != event:
                continue
            if job_id and record.get("job_id") != job_id:
                continue
            result.append(row)
        return result

    def http_records(self):
        return self.jsonl("http")

    def http(self, identifier, required=True):
        matches = [r for r in self.http_records() if r.get("id") == identifier]
        if len(matches) > 1:
            raise InfraError("%s: duplicate HTTP probe record %s" % (self.key, identifier))
        if not matches:
            if required:
                raise Incomplete("%s: HTTP probe %s not recorded" % (self.key, identifier))
            return None
        return Exchange(matches[0])

    def http_prefix(self, prefix):
        return [Exchange(r) for r in self.http_records() if str(r.get("id", "")).startswith(prefix)]

    def blob(self, etag):
        """Content of one object generation captured by the evaluator object store."""
        path = self.evidence.root / self.captured("ostore_blobs") / etag
        if not path.is_file() or path.is_symlink() or not path.resolve().is_relative_to(self.evidence.root):
            raise Incomplete("%s: object content %s missing" % (self.key, etag))
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != etag:
            raise InfraError("%s: captured object content differs from its ETag" % self.key)
        return data

    def jobs(self):
        return self.captured("jobs")

    def job(self, index=0, tenant=None):
        matches = [j for j in self.jobs() if j.get("plan_index") == index and (tenant is None or j.get("tenant") == tenant)]
        if not matches:
            raise Incomplete("%s: job %d not submitted/recorded" % (self.key, index))
        return matches[0]

    def faults(self, kind=None):
        return [f for f in self.captured("faults") if kind is None or f.get("kind") == kind]


class Exchange:
    """One raw HTTP exchange recorded by the evaluator's client or recording proxy."""

    def __init__(self, record):
        self.record = record
        self.id = record.get("id")
        self.start_ns, self.end_ns = record.get("start_ns"), record.get("end_ns")
        request = record.get("request") or {}
        response = record.get("response")
        self.method, self.target = request.get("method"), request.get("target")
        self.request_headers = {k.lower(): v for k, v in (request.get("headers") or {}).items()}
        self.request_body = base64.b64decode(request.get("body_b64") or "")
        self.status = response.get("status") if response else None
        self.headers = {k.lower(): v for k, v in ((response or {}).get("headers") or {}).items()}
        self.body = base64.b64decode((response or {}).get("body_b64") or "")
        self.error = record.get("error")

    def json(self):
        try:
            return strict_json(self.body)
        except ValueError:
            return None

    def error_fields(self):
        value = self.json()
        if not isinstance(value, dict) or not isinstance(value.get("error"), dict):
            return None
        return value["error"]


class Evidence:
    def __init__(self, root: Path, envelope: dict, binding: dict):
        self.root = Path(root).resolve()
        self.data = envelope
        for name in ("nonce", "submission_sha256", "plan_sha256", "evaluator_materials_sha256"):
            if envelope.get(name) != binding[name]:
                raise InfraError("evidence is not bound to this evaluation: " + name)
        self._jsonl = {}
        self._cases = {}

    def path(self, ref):
        relative = Path(ref["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise InfraError("evidence artifact path escapes the bundle: " + ref["path"])
        path = self.root / relative
        for parent in [path, *path.parents]:
            if parent == self.root:
                break
            if parent.is_symlink():
                raise InfraError("evidence artifact path contains a symlink")
        if not path.is_file():
            raise Incomplete("evidence artifact missing: " + ref["path"])
        if path.stat().st_size != ref["bytes"] or sha_file(path) != ref["sha256"]:
            raise InfraError("evidence artifact digest differs: " + ref["path"])
        return path

    def bytes(self, ref):
        return self.path(ref).read_bytes()

    def json(self, ref):
        return strict_json(self.bytes(ref))

    def jsonl(self, ref):
        key = ref["path"]
        if key not in self._jsonl:
            rows = []
            for number, line in enumerate(self.bytes(ref).decode("utf-8").splitlines()):
                if line.strip():
                    try:
                        rows.append(strict_json(line))
                    except ValueError as error:
                        raise InfraError("%s line %d: %s" % (key, number + 1, error)) from None
            self._jsonl[key] = rows
        return self._jsonl[key]

    def case(self, family, seed, completed=True) -> Case:
        key = "%s:%d" % (family, seed)
        if key not in self._cases:
            data = (self.data.get("cases") or {}).get(key)
            if data is None:
                raise Incomplete("case not collected: " + key)
            if data.get("family") != family or data.get("seed") != seed:
                raise InfraError("case identity mismatch: " + key)
            self._cases[key] = Case(self, key, data)
        case = self._cases[key]
        if completed:
            case.require_completed()
        return case
