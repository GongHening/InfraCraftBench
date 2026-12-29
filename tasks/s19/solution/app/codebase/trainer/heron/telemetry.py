# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Best-effort stage metrics pushed to the local node agent."""
from __future__ import annotations

import json
import logging
import queue
import resource
import threading
import urllib.error
import urllib.request

LOG = logging.getLogger("heron.telemetry")


class Telemetry:
    def __init__(self, cfg):
        self.cfg = cfg
        self.url = cfg.agent_url.rstrip("/") + "/v1/stage-metrics"
        self._queue = queue.Queue(maxsize=64)
        self._thread = threading.Thread(target=self._run, name="heron-telemetry", daemon=True)
        self._thread.start()

    def step(self, result) -> None:
        payload = {
            "job_id": self.cfg.job_id,
            "attempt_id": self.cfg.attempt_id,
            "stage": self.cfg.stage,
            "step": result.step,
            "step_time_ms": result.wall_s * 1000.0,
            "busy_ms": result.busy_s * 1000.0,
            "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
            "loss": None if result.loss is None else float(result.loss),
        }
        try:
            self._queue.put_nowait(payload)
        except queue.Full:
            LOG.debug("telemetry queue full, dropping step %d", result.step)

    def _run(self) -> None:
        while True:
            payload = self._queue.get()
            data = json.dumps(payload).encode()
            request = urllib.request.Request(self.url, data=data, method="POST",
                                             headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=2) as response:
                    response.read()
            except (OSError, urllib.error.URLError) as exc:
                LOG.debug("telemetry push failed: %s", exc)
