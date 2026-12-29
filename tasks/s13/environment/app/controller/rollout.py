# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rolling upgrades: replace the model of one replica at a time.

For each replica the controller drains it in the router, asks its engine to reload the new
version, and puts it back with the new release. The router's canary weight follows the share of
upgraded replicas, so traffic shifts gradually while the fleet converts.
"""
import json
import threading
import time
import urllib.error
import urllib.request

DRAIN_GRACE_S = 5.0


class Upstream:
    def __init__(self, router_url, admin_token):
        self.router_url = router_url.rstrip("/")
        self.admin_token = admin_token

    def post(self, url, body, timeout=10.0):
        request = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                         headers={"Content-Type": "application/json",
                                                  "Authorization": "Bearer " + self.admin_token})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read() or b"null")

    def router(self, path, body):
        return self.post(self.router_url + path, body)


class Rollout:
    def __init__(self, ident, family, version, replicas, step_interval_s):
        self.id = ident
        self.family = family
        self.version = version
        self.replicas = replicas
        self.step_interval_s = step_interval_s
        self.state = "running"
        self.upgraded = []
        self.error = None
        self.created = time.time()
        self.cancelled = threading.Event()

    @property
    def release(self):
        return "%s/%s" % (self.family, self.version)

    def view(self):
        return {"id": self.id, "model": self.family, "version": self.version, "release": self.release,
                "state": self.state, "upgraded": list(self.upgraded), "total": len(self.replicas),
                "error": self.error, "created": self.created}


class Controller:
    def __init__(self, config):
        self.config = config
        self.upstream = Upstream(config["router_url"], config.get("admin_token", ""))
        self.replicas = config["replicas"]
        self.stable = config.get("stable", "sim-7b/v1")
        self.rollouts = {}
        self.lock = threading.Lock()
        self.counter = 0

    def list(self):
        with self.lock:
            return [r.view() for r in self.rollouts.values()]

    def get(self, ident):
        with self.lock:
            rollout = self.rollouts.get(ident)
            return rollout.view() if rollout else None

    def start(self, body):
        family = body.get("model", "sim-7b")
        version = str(body.get("version", "")).strip()
        if not version:
            raise ValueError("version is required")
        with self.lock:
            if any(r.state == "running" for r in self.rollouts.values()):
                raise RuntimeError("a rollout is already running")
            self.counter += 1
            rollout = Rollout("ro-%d" % self.counter, family, version, [r["name"] for r in self.replicas],
                              float(body.get("step_interval_s", self.config.get("step_interval_s", 30))))
            self.rollouts[rollout.id] = rollout
        threading.Thread(target=self._run, args=(rollout,), name=rollout.id, daemon=True).start()
        return rollout.view()

    def rollback(self, ident):
        with self.lock:
            rollout = self.rollouts.get(ident)
            if rollout is None:
                return None
            rollout.cancelled.set()
            rollout.state = "rolled_back"
        # Stop sending new traffic to the new version; upgraded replicas are left as they are so
        # that the operator can inspect them.
        self.upstream.router("/admin/v1/canary", {"release": rollout.release, "weight": 0})
        return rollout.view()

    def _engine(self, name):
        for replica in self.replicas:
            if replica["name"] == name:
                return replica["engine_url"].rstrip("/")
        raise KeyError(name)

    def _run(self, rollout):
        try:
            for name in rollout.replicas:
                if rollout.cancelled.is_set():
                    return
                self.upstream.router("/admin/v1/replicas/" + name, {"state": "draining"})
                time.sleep(DRAIN_GRACE_S)
                try:
                    # The reload blocks for the whole model load; do not hold the rollout on it.
                    self.upstream.post(self._engine(name) + "/admin/v1/reload", {"release": rollout.version},
                                       timeout=3.0)
                except (TimeoutError, urllib.error.URLError) as error:
                    if "timed out" not in str(error):
                        raise
                self.upstream.router("/admin/v1/replicas/" + name, {"state": "active", "release": rollout.release})
                rollout.upgraded.append(name)
                weight = round(100 * len(rollout.upgraded) / len(rollout.replicas))
                if weight >= 100:
                    self.upstream.router("/admin/v1/stable", {"release": rollout.release})
                    self.upstream.router("/admin/v1/canary", {"release": "", "weight": 0})
                    self.stable = rollout.release
                else:
                    self.upstream.router("/admin/v1/canary", {"release": rollout.release, "weight": weight})
                if rollout.cancelled.wait(rollout.step_interval_s):
                    return
            rollout.state = "completed"
        except Exception as error:  # surfaced through GET /admin/v1/rollouts
            rollout.state = "failed"
            rollout.error = "%s: %s" % (type(error).__name__, error)
