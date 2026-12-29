"""Reductions of the evaluator object-store operation log (applied writes ordered by generation)."""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys

from model import Incomplete, Violation, require, strict_json

sys.path.insert(0, str(Path(__file__).resolve().parent / "oracle_workload"))
import blobcodec  # noqa: E402

VERSION_KEY = re.compile(r"^jobs/(?P<job>[a-z][a-z0-9-]{2,62})/versions/(?P<version>\d{19})/(?P<name>shard-\d{4}|manifest\.json)$")
CHECKPOINT_KEY = re.compile(r"^jobs/(?P<job>[a-z][a-z0-9-]{2,62})/checkpoints/(?P<version>\d{19})/(?P<name>.+)$")
LATEST_KEY = re.compile(r"^jobs/(?P<job>[a-z][a-z0-9-]{2,62})/LATEST$")


class ObjectLog:
    def __init__(self, case):
        self.case = case
        self.entries = case.jsonl("ostore_log")
        self.writes = sorted((e for e in self.entries if e.get("method") in ("PUT", "DELETE") and e.get("generation") is not None),
                             key=lambda e: e["generation"])
        generations = [e["generation"] for e in self.writes]
        if len(set(generations)) != len(generations):
            raise Incomplete("%s: object-store log repeats a generation" % case.key)

    def for_job(self, job_id, bucket):
        return [e for e in self.writes if e["bucket"] == bucket and (e.get("key") or "").startswith("jobs/%s/" % job_id)]

    def states(self, bucket):
        """Yield (entry, state-after) in generation order; state maps key -> entry of the live object."""
        state = {}
        for entry in self.writes:
            if entry["bucket"] != bucket:
                continue
            if entry["method"] == "PUT":
                state[entry["key"]] = entry
            else:
                state.pop(entry["key"], None)
            yield entry, state

    def content(self, entry):
        return self.case.blob(entry["etag"])

    def latest_history(self, job_id, bucket):
        """Applied LATEST writes: [{entry, value, end_ns}] in generation order."""
        history = []
        for entry in self.writes:
            if entry["bucket"] == bucket and entry["method"] == "PUT" and entry["key"] == "jobs/%s/LATEST" % job_id:
                value = strict_json(self.content(entry))
                require(isinstance(value, dict) and value.get("format") == "rlpost-latest-v1" and value.get("job_id") == job_id,
                        "LATEST content is not rlpost-latest-v1 of the job")
                history.append({"entry": entry, "value": value, "end_ns": entry["end_ns"]})
        return history

    def check_publication(self, job_id, bucket, tenant):
        """Verify every LATEST write: complete, digest-valid manifest at application; never backwards."""
        published, state, previous = {}, {}, None
        for entry in self.writes:
            if entry["bucket"] != bucket:
                continue
            key = entry.get("key") or ""
            if entry["method"] == "PUT":
                match = VERSION_KEY.match(key)
                if match and match.group("job") == job_id:
                    require(entry["size"] <= blobcodec.CHUNK_BYTES, "version object larger than 4194304 bytes: " + key)
                    if int(match.group("version")) in published and key in state and state[key]["etag"] != entry["etag"]:
                        raise Violation("object of published version overwritten with different bytes: " + key)
                state[key] = entry
            else:
                state.pop(key, None)
            if entry["method"] != "PUT" or key != "jobs/%s/LATEST" % job_id:
                continue
            value = strict_json(self.content(entry))
            require(value.get("format") == "rlpost-latest-v1" and value.get("job_id") == job_id, "malformed LATEST")
            version, manifest_key = value["version"], value["manifest_key"]
            require(manifest_key == blobcodec.manifest_key(job_id, version), "LATEST names a noncanonical manifest key")
            if previous is not None:
                require(version >= previous, "LATEST moved backwards from %d to %d" % (previous, version))
            if previous is None:
                require((entry.get("condition") or {}).get("if_none_match") is True, "first LATEST write was not If-None-Match: *")
            else:
                require((entry.get("condition") or {}).get("if_match") is not None, "LATEST replaced without If-Match")
            manifest_entry = state.get(manifest_key)
            require(manifest_entry is not None and manifest_entry["etag"] == value["manifest_sha256"],
                    "LATEST for version %d written before its manifest existed with the listed sha256" % version)
            manifest = strict_json(self.content(manifest_entry))
            require(manifest.get("format") == "rlpost-weights-v1" and manifest.get("job_id") == job_id
                    and manifest.get("version") == version and manifest.get("tenant") == tenant, "manifest identity differs")
            header = manifest["blob"]
            blobcodec.validate_header(header)
            chunks = []
            for index, chunk in enumerate(header["chunks"]):
                require(chunk.get("key") == blobcodec.shard_key(job_id, version, index), "noncanonical shard key")
                shard = state.get(chunk["key"])
                require(shard is not None and shard["etag"] == chunk["sha256"] and shard["size"] == chunk["bytes"],
                        "LATEST for version %d written while shard %d was missing or different" % (version, index))
                chunks.append(self.content(shard))
            try:
                blob = blobcodec.join_chunks(header, chunks)
            except ValueError as error:
                raise Violation("published version %d does not decode: %s" % (version, error)) from None
            digest = blobcodec.digest_from_blob(header, blob)
            require(digest == manifest["param_sha256"], "manifest param_sha256 differs from its shards")
            if version in published:
                require(published[version]["param_sha256"] == digest, "version %d published with two different contents" % version)
            else:
                published[version] = {"param_sha256": digest, "end_ns": entry["end_ns"], "generation": entry["generation"],
                                      "manifest_sha256": value["manifest_sha256"]}
            previous = version
        return published

    def deletions(self, job_id, bucket):
        result = []
        for entry in self.writes:
            if entry["bucket"] == bucket and entry["method"] == "DELETE":
                match = VERSION_KEY.match(entry.get("key") or "")
                if match and match.group("job") == job_id:
                    result.append((int(match.group("version")), entry))
        return result

    def failed_version_reads(self, job_id, bucket):
        result = []
        for entry in self.entries:
            if entry.get("bucket") == bucket and entry.get("method") in ("GET", "HEAD") and entry.get("status") == 404:
                match = VERSION_KEY.match(entry.get("key") or "")
                if match and match.group("job") == job_id:
                    result.append((int(match.group("version")), entry))
        return result

    def checkpoints(self, job_id, bucket):
        """Committed checkpoint.json writes with their member verification at application."""
        commits, state = [], {}
        for entry in self.writes:
            if entry["bucket"] != bucket:
                continue
            key = entry.get("key") or ""
            if entry["method"] == "PUT":
                state[key] = entry
            else:
                state.pop(key, None)
            match = CHECKPOINT_KEY.match(key)
            if entry["method"] != "PUT" or not match or match.group("job") != job_id or match.group("name") != "checkpoint.json":
                continue
            document = strict_json(self.content(entry))
            version = int(match.group("version"))
            require(document.get("format") == "rlpost-checkpoint-v1" and document.get("job_id") == job_id
                    and document.get("version") == version, "checkpoint.json identity differs")
            names = set()
            prefix = blobcodec.checkpoint_prefix(job_id, version)
            for member in document.get("members", []):
                require(member["key"] == prefix + member["name"], "checkpoint member outside its prefix")
                live = state.get(member["key"])
                require(live is not None and live["etag"] == member["sha256"] and live["size"] == member["bytes"],
                        "checkpoint %d committed before member %s existed with its digest" % (version, member["name"]))
                names.add(member["name"])
            for required in ("trainer/model/header.json", "trainer/optim/header.json", "trainer/extra.json"):
                require(required in names, "checkpoint %d lacks %s" % (version, required))
            for part in ("model", "optim"):
                header = json.loads(self.content(state[prefix + "trainer/%s/header.json" % part]))
                for index in range(len(header.get("chunks", []))):
                    require("trainer/%s/chunk-%04d" % (part, index) in names, "checkpoint %d lacks a %s chunk" % (version, part))
            require(any(name.startswith("platform/") for name in names), "checkpoint %d has no platform state member" % version)
            commits.append({"version": version, "updates_applied": document["updates_applied"],
                            "start_ns": entry["start_ns"], "end_ns": entry["end_ns"],
                            "generation": entry["generation"], "key": key})
        return commits

    def live_checkpoints_over_time(self, job_id, bucket):
        """[(end_ns, number of live checkpoint.json objects)] after each relevant write."""
        live, series = set(), []
        for entry in self.writes:
            match = CHECKPOINT_KEY.match(entry.get("key") or "")
            if entry["bucket"] != bucket or not match or match.group("job") != job_id or match.group("name") != "checkpoint.json":
                continue
            if entry["method"] == "PUT":
                live.add(entry["key"])
            else:
                live.discard(entry["key"])
            series.append((entry["end_ns"], len(live)))
        return series

    def principals(self, bucket):
        return {e.get("principal") for e in self.entries if e.get("bucket") == bucket and e.get("status") not in (401, 403)}
