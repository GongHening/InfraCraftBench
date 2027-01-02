# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Serve immutable regional registry versions on a local SimAccel device."""
from __future__ import annotations

from hashlib import file_digest
import json
import math
import os
from pathlib import Path
import re
import shutil
import tempfile
import threading
import time

import simaccel
from completions import MAX_TOKENS, PENDING, TOKEN, output_buffer, recover, response
from lease import APIError

REQUEST_ID = re.compile(r"[A-Za-z0-9._-]{1,48}")
REFERENCE = re.compile(r"([a-z0-9-]{1,32})@([1-9][0-9]{0,15})")
STEP_DEADLINE_MS = 2000
IDLE_PROBE_INTERVAL_S = 4


class Inference:
    def __init__(self, journal, store, config):
        import simtok

        self.journal = journal
        self.store = store
        self.region = config["region"]
        self.tenants = tuple(config["credentials"]["tenants"])
        self.socket = config["simaccel_socket"]
        self.staging = Path(config["device_data"]) / "twl-weights"
        self.staging.mkdir(parents=True, exist_ok=True)
        for unfinished in self.staging.glob("stage-*"):    # left by a killed predecessor
            shutil.rmtree(unfinished, ignore_errors=True)
        self.tokenizer = simtok.load(config["simtok_vocab"])
        self.device = None
        self.taken_over = False
        self.device_lock = threading.Lock()
        self.health_lock = threading.Lock()
        self.recheck = 0.
        self.ready = False
        self.last_step = time.monotonic()
        self.pending_cleanup = []

    def connection(self):
        return simaccel.Client(self.socket, connect_timeout_ms=300, call_deadline_ms=500,
                               step_deadline_ms=STEP_DEADLINE_MS, load_deadline_ms=25000)

    def healthy(self):
        with self.health_lock:
            if time.monotonic() >= self.recheck:
                self.recheck = time.monotonic() + 0.75
                try:
                    with self.connection() as client:
                        if not self.taken_over:
                            # Blocks and sequences of a killed predecessor would block every later load.
                            client.device_info()
                            client.reset()
                            self.taken_over = True
                        stats = client.stats()
                        # GetDeviceInfo can report READY during a HANG. An in-flight
                        # Step beyond its execution deadline cannot serve requests.
                        self.ready = (stats.state == simaccel.SA_STATE_READY and
                                      (not stats.step_in_flight or
                                       stats.step_in_flight_age_ns < STEP_DEADLINE_MS * 1_000_000))
                except (simaccel.SimAccelError, OSError):
                    self.ready = False
            return self.ready

    def preload_base_model(self, client, report):
        """Warm the smallest locally published base model on an empty device."""
        candidate = None
        with self.journal.lock:
            for tenant in self.tenants:
                aliases, _ = self.journal.items(tenant, "aliases")
                for alias in aliases:
                    version = self.version(tenant, alias["ref"])
                    if version["adapter"] is not None:
                        continue
                    size = sum(int(obj["bytes"]) for obj in version["objects"])
                    if candidate is None or size < candidate[0]:
                        candidate = size, tenant, version
        if candidate is not None:
            # Stage and verify immutable blobs outside the journal lock. The caller
            # holds the device lock, so foreground work cannot race LoadModel.
            _, tenant, version = candidate
            self.load(client, tenant, version, report)

    def probe_idle_device(self):
        if time.monotonic() - self.last_step < IDLE_PROBE_INTERVAL_S:
            return
        if not self.device_lock.acquire(blocking=False):
            return
        try:
            if time.monotonic() - self.last_step < IDLE_PROBE_INTERVAL_S:
                return
            with self.connection() as client:
                report = client.device_info()
                self.clean_pending(client, report.epoch)
                if not report.n_loaded:
                    if report.state == simaccel.SA_STATE_READY:
                        try:
                            self.preload_base_model(client, report)
                        except (APIError, KeyError, ValueError):
                            # A stale alias or an invalid manifest must not stop health checks.
                            pass
                    return
                model = report.loaded[0]
                blocks, _, epoch = client.alloc_blocks(1)
                sequence = None
                try:
                    sequence, _ = client.open_seqs([("sys:twl-health", model.model, 0, 0., 1., 0)])
                    client.step(sequence, [simaccel.SA_STEP_PREFILL | simaccel.SA_STEP_NO_SAMPLE],
                                [0], [1], [0], [1], [report.eos_token], blocks)
                finally:
                    self.last_step = time.monotonic()
                    self.release_sequence(client, sequence, blocks, epoch)
        except (simaccel.SimAccelError, OSError):
            # A stats query on the next health sample distinguishes a long
            # running Step from a connection failure or a completed operation.
            pass
        finally:
            self.device_lock.release()

    def release_sequence(self, client, sequence, blocks, epoch):
        try:
            if sequence is not None:
                client.close_seqs(sequence)
            client.free_blocks(blocks, epoch)
        except simaccel.SimAccelError:
            self.pending_cleanup.append((sequence, blocks, epoch))

    def clean_pending(self, client, current_epoch):
        pending, self.pending_cleanup = self.pending_cleanup, []
        for sequence, blocks, epoch in pending:
            if epoch == current_epoch:
                self.release_sequence(client, sequence, blocks, epoch)

    def version(self, tenant, ref):
        pinned = REFERENCE.fullmatch(ref)
        try:
            with self.journal.lock:
                if not pinned:
                    ref = self.journal.get(tenant, "aliases", ref)["ref"]
                    pinned = REFERENCE.fullmatch(ref)
                return self.journal.get(tenant, "model/" + pinned[1], pinned[2])
        except APIError as error:
            if error.code == "NOT_FOUND" and pinned:
                raise APIError("VERSION_NOT_IN_REGION", ref=ref) from error
            raise

    def request(self, raw, request_id):
        if request_id is None or not REQUEST_ID.fullmatch(request_id):
            raise APIError("BAD_REQUEST")
        body = json.loads(raw)
        if body.get("stream") or not isinstance(body["model"], str) or not isinstance(body["messages"], list):
            raise APIError("BAD_REQUEST")
        stop = body.get("stop", [])
        if (not isinstance(stop, list) or len(stop) > 4
                or any(not isinstance(value, str) or not 1 <= len(value.encode()) <= 32 for value in stop)):
            raise APIError("BAD_REQUEST")
        limit = body.get("max_tokens", 256)
        seed = body.get("seed", 0)
        temp = body.get("temperature", 0)
        top_p = body.get("top_p", 1)
        if not (type(limit) is int and 1 <= limit <= MAX_TOKENS and type(seed) is int and -(1 << 63) <= seed < (1 << 63)
                and type(temp) in (float, int) and 0 <= temp <= 2 and type(top_p) in (float, int) and 0 < top_p <= 1):
            raise APIError("BAD_REQUEST")
        if any(not isinstance(m, dict) or m.get("role") not in ("assistant", "system", "user")
               or not isinstance(m.get("content"), str) for m in body["messages"]):
            raise APIError("BAD_REQUEST")
        prompt = self.tokenizer.encode_chat(body["messages"])
        return body, prompt, stop, limit, seed & ((1 << 64) - 1), temp, top_p

    def weights(self, tenant, release, version):
        references = {}
        if version:
            references = {Path(obj["key"]).name: obj for obj in version["objects"]}
            # The manifest object may have any name.
            manifest = next(obj for obj in version["objects"] if obj["sha256"] == version["manifest_sha256"])
        else:
            prefix = "releases/" + release + "/"
            with self.journal.lock:
                manifest = self.store.file(tenant, {"namespace": "weights", "key": prefix + "MANIFEST.json"})
        source = self.journal.blob(manifest["sha256"])
        data = json.loads(source.read_text())
        if data["release"] != release:
            raise APIError("NOT_SERVING")
        target = self.staging / manifest["sha256"]
        if target.is_dir():
            return str(target)
        with tempfile.TemporaryDirectory(prefix="stage-", dir=self.staging) as staging:
            saving = Path(staging) / "manifest"
            saving.mkdir()
            shutil.copyfile(source, saving / "MANIFEST.json")
            for item in data["files"]:
                name = item["name"]
                if Path(name).name != name or name in (".", "..", "MANIFEST.json"):
                    raise APIError("BAD_REQUEST")
                if version:
                    reference = references[name]
                else:
                    with self.journal.lock:
                        reference = self.store.file(tenant, {"namespace": "weights", "key": prefix + name})
                if reference["sha256"] != item["sha256"]:
                    raise APIError("NOT_SERVING")
                path = saving / name
                shutil.copyfile(self.journal.blob(reference["sha256"]), path)
                with path.open("rb") as stream:
                    checksum = file_digest(stream, "sha256").hexdigest()
                if checksum != item["sha256"]:
                    raise APIError("NOT_SERVING")
            os.rename(saving, target)
        return str(target)

    def load(self, client, tenant, version, report):
        native = version["native_release"]
        adapter = version["adapter"]
        name, release = native.rsplit("-", 1)
        models = report.loaded[:report.n_loaded]
        model = next((m for m in models if (m.model_id.decode(), m.version.decode()) == (name, release)), None)
        if model is None:
            model, _, _ = client.load_model(name, release, self.weights(tenant, native, None if adapter else version))
        if adapter is None:
            return model, 0
        name, release = adapter["release"].rsplit("-", 1)
        loaded_adapters = report.loaded_loras[:report.n_loaded_loras]
        lora = next((a.lora for a in loaded_adapters
                     if a.model == model.model and (a.lora_id.decode(), a.version.decode()) == (name, release)), None)
        if lora is None:
            result, _, _ = client.load_lora(model.model, name, release, self.weights(tenant, adapter["release"], version))
            lora = result.lora
        return model, lora

    @staticmethod
    def samples(client, device, sequence, blocks, prompt, maximum, buffer):
        def slot(index):
            return (buffer, index * TOKEN.size) if buffer is not None else None

        index = 0
        while index < len(prompt):
            tokens = prompt[index:index + device.max_step_tokens]
            last = index + len(tokens) == len(prompt)
            flags = simaccel.SA_STEP_PREFILL | (0 if last else simaccel.SA_STEP_NO_SAMPLE)
            appended = blocks if index == 0 else []
            token = client.step(sequence, [flags], [index], [len(tokens)], [0 if appended else len(blocks)],
                                [len(appended)], tokens, appended, token_output=slot(0) if last else None)[0][0]
            index += len(tokens)
        yield token
        for i in range(1, maximum):
            token = client.step(sequence, [0], [len(prompt) + i - 1], [1], [len(blocks)], [0], [token], [],
                                token_output=slot(i))[0][0]
            yield token

    def step(self, client, model, lora, device, request_id, parsed, ledger, header):
        _, prompt, stops, maximum, seed, temperature, top_p = parsed
        if not prompt or len(prompt) + maximum - 1 > model.max_context:
            raise APIError("BAD_REQUEST")
        required = math.ceil((len(prompt) + maximum - 1) / device.block_tokens)
        blocks, _, epoch = client.alloc_blocks(required)
        sequence = None
        try:
            sequence, _ = client.open_seqs([(request_id, model.model, lora, temperature, top_p, seed)])
            header.update(prompt=len(prompt), maximum=maximum, eos=device.eos_token, stops=stops)
            with output_buffer(ledger, header) as buffer:
                tokens = self.samples(client, device, sequence, blocks, prompt, maximum, buffer)
                result = response(self.tokenizer, header, tokens)
                if result is None:
                    raise APIError("UNAVAILABLE")
                if ledger is not None:
                    ledger.complete(*header["unit"], result)
                return result
        finally:
            self.last_step = time.monotonic()
            self.release_sequence(client, sequence, blocks, epoch)

    def complete(self, tenant, rid, parsed, version, ledger, unit, fingerprint):
        if not self.healthy():
            raise APIError("NOT_SERVING")
        release = version["native_release"]
        if version["adapter"]:
            release += "+" + version["adapter"]["release"]
        header = {"unit": [tenant, unit, fingerprint],
                  "response": {"id": rid, "object": "chat.completion", "created": int(time.time()),
                               "model": version["ref"], "system_fingerprint": release}}
        started = False
        try:
            # LoadModel requires an empty block pool. This lock guards the release cache and the pool together.
            with self.device_lock:
                if ledger is not None and (ledger.journal.directory / PENDING).exists():
                    recover(ledger, self.tokenizer)
                    with ledger.journal.lock:
                        replay = ledger.replay(tenant, unit, fingerprint)
                        if replay is not None:
                            ledger.abort(tenant, unit)
                            return replay
                if self.device is None:
                    self.device = self.connection()
                if not self.healthy():
                    raise APIError("NOT_SERVING")
                report = self.device.device_info()
                self.clean_pending(self.device, report.epoch)
                if report.state != simaccel.SA_STATE_READY:
                    raise APIError("NOT_SERVING")
                model, lora = self.load(self.device, tenant, version, report)
                started = True
                return self.step(self.device, model, lora, report, tenant + "/" + rid, parsed, ledger, header)
        except simaccel.SimAccelError as error:
            with self.device_lock:
                if self.device is not None:
                    self.device.close()
                    self.device = None
            raise APIError("UNAVAILABLE" if started else "NOT_SERVING") from error
