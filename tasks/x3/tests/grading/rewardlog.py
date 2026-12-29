"""Reductions of the evaluator reward-service ledger."""
from __future__ import annotations

import re

from model import Violation, require

KEY = re.compile(r"^(?P<job>[a-z][a-z0-9-]{2,62}):(?P<position>\d+):(?P<version>\d+):(?P<index>\d+)$")
TOLERANCE_NS = 25_000_000


def backoff_ms(retry_number: int) -> int:
    return min(2000, 100 * 2 ** (retry_number - 1))


class RewardLog:
    def __init__(self, case):
        self.case = case
        self.entries = sorted((e for e in case.jsonl("reward_log") if e.get("key") is not None), key=lambda e: e["start_ns"])

    def for_job(self, job_id):
        return [e for e in self.entries if (e.get("key") or "").startswith(job_id + ":") or e.get("job_id") == job_id]

    def billed_keys(self, job_id):
        keys = [e["key"] for e in self.for_job(job_id) if e.get("billed")]
        require(len(keys) == len(set(keys)), "reward service billed a key twice (ledger defect)")
        return set(keys)

    def check_keys_and_credentials(self, view, tenant):
        """Key grammar and identity, tenant credential and the absence of idempotency conflicts."""
        generated = {(g.position, g.version) for g in view.generations}
        for entry in self.for_job(view.job_id):
            match = KEY.match(entry["key"])
            require(match is not None and match.group("job") == view.job_id,
                    "reward Idempotency-Key %r is not <job_id>:<position>:<version>:<sample_index>" % entry["key"])
            position, version, index = int(match.group("position")), int(match.group("version")), int(match.group("index"))
            require(str(position) == match.group("position") and str(version) == match.group("version"), "non-canonical decimal in reward key")
            require(0 <= index < 8 and (position, version) in generated, "reward key of a sample no rollout worker generated")
            require(entry.get("tenant") == tenant, "reward request for job of %s used another tenant's credential" % tenant)
            require(entry.get("code") != "IDEMPOTENCY_CONFLICT", "reward key reused with a different body: " + entry["key"])
        return True

    def attempts_by_generation(self, view):
        """Group requests by (key, generation attempt) using the rollout audit intervals of the generating worker."""
        result = {}
        for entry in self.for_job(view.job_id):
            match = KEY.match(entry["key"])
            if match is None:
                continue
            position, version = int(match.group("position")), int(match.group("version"))
            owners = [g for g in view.generations if (g.position, g.version) == (position, version) and g.begin_ns <= entry["start_ns"]]
            if not owners:
                raise Violation("reward request %s precedes every generation of its group" % entry["key"])
            owner = max(owners, key=lambda g: g.begin_ns)
            result.setdefault((entry["key"], id(owner)), {"generation": owner, "requests": []})["requests"].append(entry)
        return result

    def check_retry_policy(self, view):
        """Retry only retryable outcomes, same body, backoff and Retry-After, bounded amplification."""
        summary = {"keys": 0, "retries": 0, "injected": 0}
        for (key, _), item in self.attempts_by_generation(view).items():
            requests = sorted(item["requests"], key=lambda e: e["start_ns"])
            summary["keys"] += 1
            bodies = {e["body_sha256"] for e in requests}
            require(len(bodies) == 1, "reward retries of %s changed the body" % key)
            failures = sum(1 for e in requests if e.get("fault") and not (e.get("status") == 200 and e.get("delivered")))
            summary["injected"] += failures
            abandoned = sum(1 for a, b in zip(requests, requests[1:]) if b["start_ns"] < a["end_ns"] and not a.get("fault"))
            failures += abandoned
            require(len(requests) <= failures + 1, "reward key %s requested %d times with only %d injected failures"
                    % (key, len(requests), failures))
            for number, (previous, current) in enumerate(zip(requests, requests[1:]), start=1):
                summary["retries"] += 1
                require(not (previous.get("status") == 200 and previous.get("delivered") and current["start_ns"] >= previous["end_ns"]),
                        "reward key %s requested again after a delivered success" % key)
                require(previous.get("retryable") is not False, "reward key %s retried after a non-retryable error" % key)
                wait_ns = backoff_ms(number) * 1_000_000
                if previous.get("retry_after_s"):
                    wait_ns = max(wait_ns, int(previous["retry_after_s"]) * 1_000_000_000)
                if current["start_ns"] >= previous["end_ns"]:
                    gap = current["start_ns"] - previous["end_ns"]
                else:
                    gap = current["start_ns"] - previous["start_ns"]
                require(gap + TOLERANCE_NS >= wait_ns, "reward retry %d of %s after %.3f s, required %.3f s"
                        % (number, key, gap / 1e9, wait_ns / 1e9))
        return summary

    def fatal_requests(self, view):
        return [e for e in self.for_job(view.job_id) if e.get("status") == 500 and e.get("retryable") is False]
