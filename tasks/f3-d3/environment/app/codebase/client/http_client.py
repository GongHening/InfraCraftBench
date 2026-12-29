# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small read-only protocol helper; the runner remains participant-owned."""
from __future__ import annotations
import json
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import urlopen


class APIError(Exception):
    def __init__(self, status: int, body: dict):
        self.status, self.body = status, body
        super().__init__(f"HTTP {status}: {body}")


class Client:
    def __init__(self, base_url: str, timeout: float = 5.0):
        self.base_url, self.timeout = base_url.rstrip("/"), timeout

    def get(self, path: str, **query):
        url = self.base_url + path
        if query:
            url += "?" + urlencode(query)
        try:
            with urlopen(url, timeout=self.timeout) as response:
                return json.load(response)
        except HTTPError as error:
            raise APIError(error.code, json.load(error)) from error

    def status(self, job_id: str):
        return self.get("/api/v1/jobs/" + quote(job_id, safe=""))

    def metrics(self, job_id: str, from_step: int = 0, limit: int = 100):
        return self.get("/api/v1/jobs/" + quote(job_id, safe="") + "/metrics",
                        from_step=from_step, limit=limit)

    def checkpoints(self, job_id: str):
        return self.get("/api/v1/jobs/" + quote(job_id, safe="") + "/checkpoints")

    def events(self, job_id: str, after_seq: int = -1, limit: int = 100):
        return self.get("/api/v1/jobs/" + quote(job_id, safe="") + "/events",
                        after_seq=after_seq, limit=limit)
