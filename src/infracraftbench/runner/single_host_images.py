"""Resolve Docker container image identities without blocking lifecycle capture."""
from concurrent.futures import ThreadPoolExecutor
import json
import re
import threading
import time

from .docker import DockerError


IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
MUTATIONS = {"tag", "untag", "pull", "load", "import", "delete"}


def _reference_key(reference):
    if IMAGE_ID.fullmatch(reference):
        return reference
    registry, slash, remainder = reference.partition("/")
    if not slash or not ("." in registry or ":" in registry or registry == "localhost"):
        registry, remainder = "docker.io", reference
    if registry in ("docker.io", "index.docker.io", "registry-1.docker.io"):
        registry = "docker.io"
        if "/" not in remainder:
            remainder = "library/" + remainder
    if "@" not in remainder and ":" not in remainder.rsplit("/", 1)[-1]:
        remainder += ":latest"
    return f"{registry}/{remainder}"


class ImageObservations:
    def __init__(self, engine):
        self.engine = engine
        self.pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="cb-image-inspect")
        self.slots = threading.BoundedSemaphore(8)
        self.lock = threading.Lock()
        self.closed = False
        self.containers = {}
        self.diagnostics = {}
        self.changes = {}
        self.tag_lookups = {}

    def record_event(self, event):
        if event["Type"] != "image" or event["Action"] not in MUTATIONS:
            return
        actor = event["Actor"]
        references = (actor["ID"], actor["Attributes"].get("name"))
        with self.lock:
            for reference in references:
                if isinstance(reference, str) and reference:
                    key = _reference_key(reference)
                    self.changes.setdefault(key, set()).add(event["timeNano"])

    def schedule(self, identity, action):
        with self.lock:
            if self.closed or self.containers.get(identity):
                return
            if not self.slots.acquire(blocking=False):
                self._diagnostic(identity, action, "probe queue full")
                return
            self.pool.submit(self._inspect_container, identity, action)

    def _diagnostic(self, identity, action, outcome):
        self.diagnostics.setdefault(identity, []).append({"event": action, "outcome": outcome})

    def _inspect_container(self, identity, action):
        try:
            with self.lock:
                if self.containers.get(identity):
                    return
            result = self.engine.run("container", "inspect", "--format", "{{.Image}}", identity,
                                     check=False, timeout=5)
            image_id = result.stdout.strip()
            with self.lock:
                if result.returncode == 0 and IMAGE_ID.fullmatch(image_id):
                    self.containers.setdefault(identity, set()).add(image_id)
                    self._diagnostic(identity, action, image_id)
                else:
                    self._diagnostic(identity, action, f"unavailable (exit {result.returncode})")
        except DockerError as exc:
            with self.lock:
                self._diagnostic(identity, action, str(exc))
        finally:
            self.slots.release()

    def close(self):
        with self.lock:
            self.closed = True
        self.pool.shutdown(wait=True)

    def _tags_after_run(self, references):
        for reference in sorted(references):
            try:
                result = self.engine.run("image", "inspect", "--format", "{{.Id}}", reference,
                                         check=False, timeout=10)
                image_id = result.stdout.strip()
                ok = result.returncode == 0 and IMAGE_ID.fullmatch(image_id)
                self.tag_lookups[reference] = {
                    "image_id": image_id if ok else None, "lookup_ns": time.time_ns(),
                    "diagnostic": None if ok else f"unavailable (exit {result.returncode})",
                }
            except DockerError as exc:
                self.tag_lookups[reference] = {"image_id": None, "diagnostic": str(exc)}

    def resolve(self, containers, read_late_events):
        # A tag fallback requires mutation coverage until after the final tag lookup.
        references = {
            row["image"] for identity, row in containers.items()
            if row["events"].get("start") and not self.containers.get(identity)
            and row["image"] and not IMAGE_ID.fullmatch(row["image"])
        }
        self._tags_after_run(references)
        tag_history = "not-needed"
        if any(lookup["image_id"] for lookup in self.tag_lookups.values()):
            try:
                for line in read_late_events():
                    self.record_event(json.loads(line))
                tag_history = "observed"
            except (DockerError, ValueError, KeyError, TypeError) as exc:
                tag_history = f"unavailable: {exc}"

        for identity, row in containers.items():
            direct = self.containers.get(identity, set())
            reference = row["image"]
            image_id = method = None
            immutable = reference and IMAGE_ID.fullmatch(reference)
            if direct and immutable and direct != {reference}:
                self._diagnostic(identity, "resolve", "container inspect differs from immutable Docker event image ID")
            elif len(direct) == 1:
                image_id, = direct
                method = "container-inspect"
            elif len(direct) > 1:
                self._diagnostic(identity, "resolve", "conflicting container image IDs")
            elif immutable:
                image_id = reference
                method = "immutable-docker-event-image-id"
            elif reference in self.tag_lookups and tag_history == "observed":
                lookup = self.tag_lookups[reference]
                first = min((value for times in row["events"].values() for value in times), default=0)
                changes = self.changes.get(_reference_key(reference), ())
                if lookup["image_id"] and not any(first <= change <= lookup["lookup_ns"] for change in changes):
                    image_id = lookup["image_id"]
                    method = "unchanged-image-reference-after-run"
                elif lookup["image_id"]:
                    self._diagnostic(identity, "resolve", "ambiguous tag mutation")
            row.update(image_id=image_id, image_observation=method)

        return {
            "container_probes": self.diagnostics,
            "tag_lookups": self.tag_lookups,
            "tag_history": tag_history,
            "tag_mutation_times_ns": {key: sorted(times) for key, times in self.changes.items()},
        }
