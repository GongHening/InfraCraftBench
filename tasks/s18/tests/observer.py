"""One job seen through the public API, with a log of every reply. Never writes a verdict."""
import json
from pathlib import Path
import re

from cluster import NODES


JOB_ID = re.compile(r"j-[0-9a-f]{12}")
TERMINAL = {"COMPLETED", "FAILED", "CANCELLED"}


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
    def __init__(self, out, request):
        Path(out).mkdir()
        self.log = Path(out) / "observations.jsonl"
        self.request = request
        self.job = None
        self.attempts = {}

    def record(self, kind, **value):
        with self.log.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"kind": kind, **value}, separators=(",", ":")) + "\n")

    def get(self, kind, path, body=None):
        receipt = self.request(path, body)
        self.record(kind, path=path, request_body=body, **receipt)
        return receipt

    def submit(self, spec):
        result = checked(self.get("submit", "/v1/jobs", spec), 201)
        if not JOB_ID.fullmatch(result["id"]):
            raise ValueError("unexpected controller job identity")
        self.job = result["id"]
        self.submitted = result

    def observe_attempt(self, attempt):
        if attempt is None:
            return
        nodes = attempt["nodes"]
        if (len(nodes) != attempt["world_size"] or len(set(nodes)) != len(nodes)
                or any(node not in NODES[1:] for node in nodes)):
            raise ValueError("invalid rank placement in controller attempt")
        identity = {key: attempt[key] for key in ("id", "world_size", "nodes", "resume_step")}
        if self.attempts.setdefault(attempt["id"], identity) != identity:
            raise ValueError("controller changed an existing attempt identity")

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
