"""Trust boundary for the external driver's s20-evidence-v1 bundle.

Every referenced file must be listed in capture.json with size and SHA-256 and
live beneath the fresh capture directory. Streams are JSON lines validated
against evidence.schema.json $defs when jsonschema is available; without it no
evidence-based check can PASS (INCONCLUSIVE).
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from common import InfraError, Missing, beneath, strict_json

HERE = Path(__file__).resolve().parent
STREAMS = ("lifecycle", "audit", "exec", "tamper", "scrapes", "proxy", "resources", "writes", "commits", "probes")


def load_validator():
    try:
        from jsonschema import Draft202012Validator
    except ImportError as error:
        raise Missing("python jsonschema package unavailable; evidence cannot be validated") from error
    schema = json.loads((HERE / "evidence.schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator, schema


class Case:
    def __init__(self, bundle: "Bundle", raw: dict):
        self.bundle, self.raw = bundle, raw
        self.id, self.kind, self.seed = raw["id"], raw["kind"], raw["seed"]
        self._streams: dict[str, list[dict]] = {}

    def require_collected(self) -> None:
        outcome = self.raw["outcome"]
        if outcome == "infra_error":
            raise InfraError(f"{self.id}: driver infrastructure error: {self.raw.get('reason')}")
        if outcome == "agent_fail":
            from common import Failure
            raise Failure(f"{self.id}: submission failed in a healthy environment: {self.raw.get('reason')}")

    def stream(self, name: str) -> list[dict]:
        if name in self.raw.get("problems", {}):
            raise Missing(f"{self.id}: stream {name} is incomplete: {self.raw['problems'][name]}")
        if name not in self._streams:
            relative = self.raw["streams"].get(name)
            if relative is None:
                raise Missing(f"{self.id}: stream {name} not captured")
            text = self.bundle.text(relative)
            rows = []
            validator = self.bundle.stream_validator(name)
            for number, line in enumerate(text.splitlines(), 1):
                if not line.strip():
                    continue
                try:
                    row = strict_json(line)
                except ValueError as error:
                    raise Missing(f"{self.id}/{name}:{number}: invalid JSON: {error}") from error
                errors = sorted(validator.iter_errors(row), key=lambda e: list(e.path))
                if errors:
                    raise Missing(f"{self.id}/{name}:{number}: {errors[0].message}")
                rows.append(row)
            self._streams[name] = rows
        return self._streams[name]

    def probes(self) -> dict[str, dict]:
        result = {}
        for row in self.stream("probes"):
            if row["id"] in result:
                raise Missing(f"{self.id}: duplicate probe record {row['id']}")
            result[row["id"]] = row
        return result


class Bundle:
    def __init__(self, root: Path, capture: dict, request: dict, nonce: str, submission_sha256: str,
                 request_sha256: str, lock: dict):
        self.root = root
        validator_class, schema = load_validator()
        errors = sorted(validator_class(schema).iter_errors(capture), key=lambda e: list(e.path))
        if errors:
            raise Missing("capture.json violates evidence.schema.json: " + errors[0].message)
        if (capture["protocol"], capture["nonce"], capture["submission_sha256"], capture["request_sha256"]) != (
                "s20-evidence-v1", nonce, submission_sha256, request_sha256):
            raise Missing("capture is not bound to this request, nonce and submission")
        if capture["environment"]["lock"] != lock:
            raise Missing("capture runtime lock differs from the evaluator lock")
        if capture["environment"]["dataset_manifest_sha256"] != request["dataset_manifest_sha256"]:
            raise Missing("capture dataset differs from the evaluator dataset")
        self.capture, self.request = capture, request
        self._validator_class, self._schema = validator_class, schema
        self._validators: dict = {}
        self.files = {}
        for entry in capture["files"]:
            if entry["path"] in self.files:
                raise Missing("duplicate evidence file " + entry["path"])
            self.files[entry["path"]] = entry
        for relative, entry in self.files.items():
            path = beneath(root, relative)
            if not path.is_file() or path.stat().st_size != entry["bytes"]:
                raise InfraError("missing or truncated evidence file " + relative)
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1 << 20), b""):
                    digest.update(block)
            if digest.hexdigest() != entry["sha256"]:
                raise InfraError("evidence digest mismatch " + relative)
        expected = {c["id"] for c in request["cases"]}
        supplied = [c["id"] for c in capture["cases"]]
        if len(set(supplied)) != len(supplied) or set(supplied) != expected:
            raise Missing("capture does not cover exactly the requested cases")
        self.cases = {}
        for raw in capture["cases"]:
            for relative in list(raw["streams"].values()) + raw.get("artifacts", []):
                if relative not in self.files:
                    raise Missing(f"{raw['id']}: unlisted evidence file {relative}")
            self.cases[raw["id"]] = Case(self, raw)

    def stream_validator(self, name: str):
        if name not in self._validators:
            definition = {"$ref": "#/$defs/" + name, "$defs": self._schema["$defs"]}
            self._validators[name] = self._validator_class(definition)
        return self._validators[name]

    def path(self, relative: str) -> Path:
        if relative not in self.files:
            raise Missing("unlisted evidence file " + str(relative))
        return beneath(self.root, relative)

    def bytes(self, relative: str) -> bytes:
        return self.path(relative).read_bytes()

    def text(self, relative: str) -> str:
        return self.bytes(relative).decode("utf-8", errors="replace")

    def observed(self, kind: str, seed: int) -> Case:
        """The case as far as it ran, for rules that hold at every moment."""
        case = self.cases.get(f"{kind}-{seed}")
        if case is None:
            raise Missing(f"case {kind}-{seed} absent from capture")
        return case

    def case(self, kind: str, seed: int) -> Case:
        case = self.observed(kind, seed)
        case.require_collected()
        return case
