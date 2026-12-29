"""Role-local readiness polling, independent of job, file and metric collection."""
from concurrent.futures import ThreadPoolExecutor
import time

from cluster import ROLES


def observe_readiness(cluster, duration=30.5):
    """Sample each actual endpoint while the same deployment stays alive. A node has 180 s to become ready."""
    def sample(role):
        observations = []
        first_ready = None
        ready_index = None
        guard = time.monotonic() + 180
        while True:
            started = time.monotonic()
            health = cluster.http("/healthz", role=role)
            readiness = cluster.http("/readyz", role=role)
            observations.append({"node": role, "at_ns": readiness["at_ns"], "health": health["status"],
                                 "ready": readiness["status"]})
            now = time.monotonic()
            if first_ready is None and health["status"] == readiness["status"] == 200:
                first_ready, ready_index = now, len(observations)
            stable = (first_ready is not None and now - first_ready >= duration
                      and len(observations) - ready_index >= 30)
            if stable or now >= guard:
                return observations
            time.sleep(max(0.0, started + 0.45 - now))

    with ThreadPoolExecutor(max_workers=len(ROLES)) as executor:
        rows = [row for ready in executor.map(sample, ROLES) for row in ready]
    return sorted(rows, key=lambda row: row["at_ns"])
