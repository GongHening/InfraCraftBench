"""Model materialization, source budgeting and live generation over the SimAccel public socket."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import time

import simaccel
import simtok
from quarry import call, Error, now_ms


def materialize(address, bucket, token, release, root):
    root = Path(root)
    prefix = f"/{bucket}/{release}/"
    status, _, raw = call(address, "GET", prefix + "MANIFEST.json", token, timeout=60)
    if status != 200:
        raise RuntimeError(f"model manifest GET returned {status}")
    manifest = json.loads(raw)
    if manifest["release"] != release or manifest["kind"] != "model":
        raise RuntimeError("model manifest names the wrong release")
    directory = root / release
    directory.mkdir(exist_ok=True, parents=True)
    for entry in manifest["files"]:
        name = entry["name"]
        if Path(name).name != name or name in (".",".."):
            raise ValueError("invalid filename in model manifest")
        path = directory / name
        if path.is_file() and path.stat().st_size == entry["bytes"]:
            with path.open("rb") as file:
                h = hashlib.sha256()
                for part in iter(lambda: file.read(1 << 20), b""):
                    h.update(part)
            if h.hexdigest() == entry["sha256"]:
                continue
        with tempfile.NamedTemporaryFile(dir=directory, delete=False) as file:
            staging = Path(file.name)
            try:
                h = hashlib.sha256()
                for first in range(0, entry["bytes"], 8 << 20):
                    last = min(first+(8 << 20),entry["bytes"])-1
                    status, _, part = call(address, "GET", prefix + name, token, timeout=60,
                                           headers={"Range": f"bytes={first}-{last}"})
                    if status != 206 or len(part) != last-first+1:
                        raise RuntimeError(f"model range GET returned {status} and {len(part)} bytes")
                    h.update(part)
                    file.write(part)
                if h.hexdigest() != entry["sha256"]:
                    raise ValueError("model SHA-256 mismatch")
                file.flush()
                os.fsync(file.fileno())
                staging.chmod(0o644)
                staging.replace(path)
            finally:
                staging.unlink(missing_ok=True)
    with tempfile.NamedTemporaryFile(dir=directory, delete=False) as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
        manifest_path = Path(f.name)
    manifest_path.chmod(0o644)
    manifest_path.replace(directory / "MANIFEST.json")
    return directory


class Generator:
    def __init__(self, settings, template_file):
        self.release = settings["config"]["generation"]["model"]
        self.budget = settings["config"]["generation"]["max_prompt_tokens"]
        self.templates = json.loads(Path(template_file).read_bytes())["templates"]
        self.tokenizer = simtok.load(os.environ["SIMTOK_VOCAB"])
        self.socket = os.environ.get("SIMACCEL_SOCKET", "/run/idd/simaccel-0.sock")
        self.device_path = materialize(settings["blobstore"]["endpoint"], settings["blobstore"]["models_bucket"],
                                       settings["credentials"]["blobstore"], self.release,
                                       os.environ.get("WEIGHTS_DIR","/var/lib/idd/weights"))
        self.device_model_path = str(Path(os.environ.get("DEVICE_WEIGHTS_DIR",str(self.device_path.parent))) / self.release)
        self.model_id, self.version = self.release.rsplit("-",1)
        self.step_lock = threading.Lock()
        self.model_lock = threading.Lock()
        self.loaded = None
        with simaccel.Client(self.socket) as device:
            self.model_for(device, device.device_info().epoch)

    def model_for(self, device, epoch):
        with self.model_lock:
            if self.loaded is None or self.loaded[0] != epoch:
                model, _, _ = device.load_model(self.model_id, self.version, self.device_model_path)
                self.loaded = (epoch, model)
            return self.loaded[1]

    def step(self, device, deadline, *args):
        with self.step_lock:
            if deadline and now_ms() >= deadline:
                raise Error("DEADLINE_EXCEEDED", False)
            until = time.monotonic() + 1
            while True:
                try:
                    return device.step(*args)
                except simaccel.SimAccelError as error:
                    if error.code != simaccel.SA_ERR_BUSY or time.monotonic() >= until:
                        raise
                    if deadline and now_ms() >= deadline:
                        raise Error("DEADLINE_EXCEEDED", False) from None
                    time.sleep(.002)

    def prepare(self, request):
        body, results, template = request["body"], request["results"], request["template"]
        form = self.templates[template]
        sources = [form["source"].format(n=i, **r) for i,r in enumerate(results,1)]
        for count in range(len(sources), -1, -1):
            block = form["separator"].join(sources[:count]) if count else form["no_sources"]
            messages = [{"role":"system","content":form["system"]},
                        {"role":"user","content":form["user"].format(sources=block,question=body["question"])}]
            prompt = self.tokenizer.encode_chat(messages)
            if len(prompt) <= self.budget:
                break
        else:
            raise Error("PROMPT_TOO_LONG")
        fields = ("collection","doc_id","doc_version","chunk_id","start","end")
        citations = [dict(n=n, **{key:r[key] for key in fields}) for n,r in enumerate(results[:count],1)]
        meta = {"template_version":template,"model":self.release,
                "embedding_model":request["embedding_model"],"index_generation":request["index_generation"],
                "citations":citations, "retrieval":{"partial":False,"missing_shards":[],
                 "results":[{k:v for k,v in r.items() if k != "text"} for r in results]}}
        return prompt, meta

    def execute(self, request):
        prompt, meta = self.prepare(request)
        deadline = request.get("deadline")
        for attempt in range(2):
            try:
                return self.generate(request, prompt, meta, deadline)
            except simaccel.SimAccelError as error:
                print(f"device RPC {error.op}: {error.name}/{error.reason_name}", flush=True)
                if deadline and now_ms() >= deadline:
                    raise Error("DEADLINE_EXCEEDED", False) from None
                if attempt or error.code not in (simaccel.SA_ERR_STALE_EPOCH, simaccel.SA_ERR_DEVICE_ERROR,
                                                simaccel.SA_ERR_NOT_FOUND, simaccel.SA_ERR_BUSY):
                    raise Error("UNAVAILABLE", False) from None
                with self.model_lock:
                    self.loaded = None

    def generate(self, request, prompt, meta, deadline):
        body, limit = request["body"], request["max_tokens"]
        if deadline and now_ms() >= deadline:
            raise Error("DEADLINE_EXCEEDED")
        timeout = max(1,min(3000, deadline-now_ms())) if deadline else 3000
        with simaccel.Client(self.socket, call_deadline_ms=timeout, step_deadline_ms=timeout) as device:
            info = device.device_info()
            model = self.model_for(device, info.epoch)
            if deadline and now_ms() >= deadline:
                raise Error("DEADLINE_EXCEEDED")
            count = (len(prompt) + limit - 2) // info.block_tokens + 1
            blocks, _, epoch = device.alloc_blocks(count)
            seqs = []
            try:
                if deadline and now_ms() >= deadline:
                    raise Error("DEADLINE_EXCEEDED")
                seqs, _ = device.open_seqs([dict(request_tag=request["request_id"], model=model.model,
                                                 temperature=body.get("temperature",0), top_p=body.get("top_p",1),
                                                 seed=int(body.get("seed","0")))])
                position = 0
                while position < len(prompt):
                    tokens = prompt[position:position + info.max_step_tokens]
                    flags = simaccel.SA_STEP_PREFILL
                    if position + len(tokens) != len(prompt):
                        flags |= simaccel.SA_STEP_NO_SAMPLE
                    keep, append = (0,blocks) if position == 0 else (count,[])
                    out, _, _, _ = self.step(device,deadline,seqs,[flags],[position],[len(tokens)],[keep],[len(append)],tokens,append)
                    position += len(tokens)
                events = [("meta", meta)]
                with self.tokenizer.stream(()) as decoder:
                    for index in range(limit):
                        token = out[0]
                        eos = token == info.eos_token
                        text = decoder.finish() if eos else decoder.push(token)
                        if not eos and index == limit-1:
                            text += decoder.finish()
                        events.append(("token", {"index":index,"text":text}))
                        if eos or index == limit-1:
                            break
                        if deadline and now_ms() >= deadline:
                            raise Error("DEADLINE_EXCEEDED",False)
                        out, _, _, _ = self.step(device,deadline,seqs,[0],[position],[1],[count],[0],[token],[])
                        position += 1
                events.append(("done", {"finish_reason":"stop" if eos else "length",
                                        "usage":{"prompt_tokens":len(prompt),"completion_tokens":index+1}}))
                return events
            finally:
                try:
                    if seqs:
                        device.close_seqs(seqs)
                finally:
                    device.free_blocks(blocks,epoch)
