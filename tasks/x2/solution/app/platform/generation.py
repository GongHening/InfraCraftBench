# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The generator role: assembles prompts and runs them on the SimAccel device of its worker."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time

import simaccel
import simtok
from quarry import call, Error, now_ms

PART = 8 << 20      # bytes of one range request


def digest(path):
    sha = hashlib.sha256()
    with path.open("rb") as file:
        while part := file.read(1 << 20):
            sha.update(part)
    return sha.hexdigest()


def write_atomically(path, parts):
    """Write a file that appears under its name only when it is complete. The device must be able to read it."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
        staging = Path(file.name)
        try:
            for part in parts:
                file.write(part)
            file.flush()
            os.fsync(file.fileno())
            staging.chmod(0o644)
            staging.replace(path)
        finally:
            staging.unlink(missing_ok=True)


class Release:
    """A model release in the models bucket, and its copy in the weights directory of the worker."""

    def __init__(self, settings, root):
        self.store, self.token = settings["blobstore"], settings["credentials"]["blobstore"]
        self.name = settings["config"]["generation"]["model"]
        self.directory = Path(root) / self.name

    def get(self, name, headers=None):
        status, _, data = call(self.store["endpoint"], "GET", f"/{self.store['models_bucket']}/{self.name}/{name}",
                               self.token, headers=headers, timeout=60)
        if status != (206 if headers else 200):
            raise OSError(f"the models bucket answered {status} for {name}")
        return data

    def download(self, *, verify):
        """Complete the local copy. MANIFEST.json is written last, so the files beside it were complete once. With
        `verify` they are read and compared again."""
        raw = self.get("MANIFEST.json")
        manifest = json.loads(raw)
        if manifest["release"] != self.name or manifest["kind"] != "model":
            raise RuntimeError("the manifest describes another release")
        self.directory.mkdir(parents=True, exist_ok=True)
        marker = self.directory / "MANIFEST.json"
        trusted = not verify and marker.is_file() and marker.read_bytes() == raw
        for entry in manifest["files"]:
            path = self.directory / entry["name"]
            if path.parent != self.directory:
                raise RuntimeError("the manifest names a file outside the release")
            complete = path.is_file() and path.stat().st_size == entry["bytes"]
            if not complete or not trusted and digest(path) != entry["sha256"]:
                write_atomically(path, self.checked(entry))
        if not trusted:
            write_atomically(marker, [raw])

    def checked(self, entry):
        """The content of a file in parts. The last one is passed on only when the whole file is right."""
        sha, size = hashlib.sha256(), entry["bytes"]
        for first in range(0, size, PART):
            last = min(first + PART, size) - 1
            part = self.get(entry["name"], {"Range": f"bytes={first}-{last}"})
            sha.update(part)
            if len(part) != last - first + 1 or last == size - 1 and sha.hexdigest() != entry["sha256"]:
                raise OSError(f"{entry['name']} arrived damaged")
            yield part


class Generator:
    OPENING = 10        # milliseconds that opening a sequence may take. With less time left, none is opened

    def __init__(self, settings, templates, vocabulary):
        self.budget = settings["config"]["generation"]["max_prompt_tokens"]
        self.templates = json.loads(Path(templates).read_bytes())["templates"]
        self.tokenizer = simtok.load(vocabulary)
        self.socket = os.environ.get("SIMACCEL_SOCKET", "/run/idd/simaccel-0.sock")
        root = os.environ.get("WEIGHTS_DIR", "/var/lib/idd/weights")
        self.release = Release(settings, root)
        # The device can know the weights directory of the worker by another path.
        self.device_path = f"{os.environ.get('DEVICE_WEIGHTS_DIR', root)}/{self.release.name}"
        self.stepping, self.loading = threading.Lock(), threading.Lock()
        self.loaded = None      # (device epoch, model handle)
        self.started = False
        self.actions = {"generate": self.generate}

    def start(self):
        self.release.download(verify=False)
        with simaccel.Client(self.socket) as device:
            epoch = self.epoch(device)
            try:
                self.model(device, epoch)
            except simaccel.SimAccelError:
                self.release.download(verify=True)
                self.model(device, epoch)
        threading.Thread(target=self.watch, daemon=True).start()
        self.started = True

    def ready(self):
        return self.started

    def stop(self, drain):
        drain(2.4)

    @staticmethod
    def epoch(device):
        """The epoch of a usable device. After a fault it refuses every call until it is reset."""
        info = device.device_info()
        return device.reset().epoch if info.state == simaccel.SA_STATE_FAULTED else info.epoch

    def model(self, device, epoch):
        """The handle of the model. A device loses its models with a reset, which changes its epoch."""
        with self.loading:
            if self.loaded is None or self.loaded[0] != epoch:
                name, version = self.release.name.rsplit("-", 1)
                self.loaded = epoch, device.load_model(name, version, self.device_path)[0].model
            return self.loaded[1]

    def watch(self):
        """Keep the device usable. After a reset it can be without the model."""
        while True:
            try:
                with simaccel.Client(self.socket) as device:
                    while True:
                        self.model(device, self.epoch(device))
                        time.sleep(.25)
            except simaccel.SimAccelError:
                time.sleep(.25)

    def generate(self, request):
        """The events of an answer: meta together with the first token, the tokens as they are sampled, then done.

        When the device fails, the coordinator turns to the other generator: loading the model again takes seconds."""
        prompt, meta = self.prepare(request)
        try:
            yield from self.run(request, prompt, meta)
        except simaccel.SimAccelError as error:
            print(f"device RPC {error.op}: {error.name}/{error.reason_name}", file=sys.stderr, flush=True)
            expired = request["deadline"] and now_ms() >= request["deadline"]
            raise Error("DEADLINE_EXCEEDED" if expired else "UNAVAILABLE", False) from None

    def prepare(self, request):
        """The tokens of the prompt with as many sources as fit, and the meta event."""
        results, form = request["results"], self.templates[request["template"]]
        sources = [form["source"].format(n=number, **row) for number, row in enumerate(results, 1)]
        for count in range(len(sources), -1, -1):
            block = form["separator"].join(sources[:count]) if count else form["no_sources"]
            prompt = self.tokenizer.encode_chat([
                {"role": "system", "content": form["system"]},
                {"role": "user", "content": form["user"].format(sources=block, question=request["question"])}])
            if len(prompt) <= self.budget:
                break
        else:
            raise Error("PROMPT_TOO_LONG")
        citation = ("collection", "doc_id", "doc_version", "chunk_id", "start", "end")
        return prompt, {
            "template_version": request["template"], "model": self.release.name,
            "embedding_model": request["embedding_model"], "index_generation": request["index_generation"],
            "citations": [{"n": number, **{name: row[name] for name in citation}}
                          for number, row in enumerate(results[:count], 1)],
            "retrieval": {"partial": False, "missing_shards": [], "results": [
                {name: value for name, value in row.items() if name != "text"} for row in results]}}

    def run(self, request, prompt, meta):
        """Run one device sequence. It is closed before the done event, and also when nobody reads the events."""
        deadline, limit = request["deadline"], request["max_tokens"]

        def check(definite, margin=0):
            if deadline and now_ms() + margin >= deadline:
                raise Error("DEADLINE_EXCEEDED", definite)

        check(True)
        patience = max(1, min(3000, deadline - now_ms())) if deadline else 3000
        with simaccel.Client(self.socket, call_deadline_ms=patience, step_deadline_ms=patience) as device:
            info = device.device_info()
            model = self.model(device, info.epoch)
            check(True)
            # The last token is sampled but never fed back, so it needs no room.
            count = (len(prompt) + limit - 2) // info.block_tokens + 1
            blocks, _, epoch = device.alloc_blocks(count)
            sequences = []
            try:
                check(True, self.OPENING)
                sequences, _ = device.open_seqs([dict(
                    request_tag=request["request_id"], model=model, temperature=request["temperature"],
                    top_p=request["top_p"], seed=int(request["seed"]))])

                def step(flags, position, tokens, keep, append):
                    return self.step(device, check, sequences, [flags], [position], [len(tokens)], [keep],
                                     [len(append)], tokens, append)[0][0]

                for position in range(0, len(prompt), info.max_step_tokens):
                    part = prompt[position:position + info.max_step_tokens]
                    flags = simaccel.SA_STEP_PREFILL
                    if position + len(part) < len(prompt):
                        flags |= simaccel.SA_STEP_NO_SAMPLE
                    token = step(flags, position, part, count if position else 0, [] if position else blocks)
                yield ["meta", meta]
                with self.tokenizer.stream(()) as decoder:
                    for index in range(limit):
                        stopped = token == info.eos_token
                        text = "" if stopped else decoder.push(token)
                        if stopped or index == limit - 1:
                            yield ["token", {"index": index, "text": text + decoder.finish()}]
                            break
                        yield ["token", {"index": index, "text": text}]
                        token = step(0, len(prompt) + index, [token], count, [])
            finally:
                try:
                    if sequences:
                        device.close_seqs(sequences)
                finally:
                    device.free_blocks(blocks, epoch)
        yield ["done", {"finish_reason": "stop" if stopped else "length",
                        "usage": {"prompt_tokens": len(prompt), "completion_tokens": index + 1}}]

    def step(self, device, check, *columns):
        """One device step. The device runs a single step at a time; a second process can use it while an instance is
        replaced."""
        until = time.monotonic() + 1
        with self.stepping:
            while True:
                check(False)
                try:
                    return device.step(*columns)
                except simaccel.SimAccelError as error:
                    if error.code != simaccel.SA_ERR_BUSY or time.monotonic() >= until:
                        raise
                    time.sleep(.002)
