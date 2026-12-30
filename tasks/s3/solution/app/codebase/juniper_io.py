# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper I/O node. The v2 wire format is documented in checkpoint-transport.md."""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import urllib.request

from juniper_store import Blob, Fenced, IDENTITY, ROLES, Store, encoded


def live_cohort(topology, job, attempt):
    """Whether all four training processes of the attempt are alive right now."""
    def live(node):
        url = "http://%s:%d/worker/status" % (node["address"], node["api_port"])
        with urllib.request.urlopen(url, timeout=2) as reply:
            status = json.load(reply)
        return status["job_id"] == job and status["attempt_id"] == attempt and status["alive"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        return all(pool.map(live, [n for n in topology["nodes"] if n["role"] == "worker"]))


def handler(store):
    class Service(BaseHTTPRequestHandler):
        disable_nagle_algorithm = True
        # A producer that vanished without closing its connection must not keep its lease forever.
        timeout = 60

        def log_message(self, *_):
            pass

        def respond(self, status, value):
            payload = encoded(value)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def json_body(self):
            size = int(self.headers["Content-Length"])
            if not 0 <= size <= 65536:
                raise ValueError("invalid control message length")
            return json.loads(self.rfile.read(size))

        def dispatch(self):
            if self.path == "/readyz" and self.command == "GET":
                return {"ok": True}
            version, job, *parts = self.path.strip("/").split("/")
            if version != "v2" or not IDENTITY.fullmatch(job):
                raise ValueError("unknown job path")
            if parts == ["catalog"] and self.command == "GET":
                return {"job_id": job, "steps": store.catalog(job)}
            if parts == ["switch"] and self.command == "POST":
                body = self.json_body()
                attempt = body.get("attempt_id")
                if attempt is not None and not IDENTITY.fullmatch(attempt):
                    raise ValueError("invalid attempt ID")
                return store.switch(job, attempt, body.get("spec"))
            if parts == ["end"] and self.command == "POST":
                self.json_body()
                return store.end(job)
            attempt, *parts = parts
            if not IDENTITY.fullmatch(attempt):
                raise ValueError("invalid attempt ID")
            if parts == ["final"] and self.command == "POST":
                self.json_body()
                return store.final(job, attempt)
            step, *parts = parts
            if not step.isdecimal() or str(int(step)) != step:
                raise ValueError("invalid checkpoint step")
            step = int(step)
            if parts == ["progress"] and self.command == "GET":
                return store.progress(job, attempt, step)
            if parts == ["publish"] and self.command == "POST":
                if self.json_body() != {"authority": 0}:
                    raise ValueError("rank zero must authorize the manifest")
                return store.publish(job, attempt, step)
            producer, name = parts
            if producer not in {"0", "1", "2", "3"}:
                raise ValueError("invalid rank")
            rank = int(producer)
            if name == "declare" and self.command == "POST":
                return store.declare(job, attempt, step, rank, self.json_body())
            if name in ROLES and self.command == "PUT":
                return store.put(job, attempt, step, rank, name, int(self.headers["Content-Length"]), self.rfile)
            raise ValueError("unsupported operation")

        def serve(self):
            try:
                value = self.dispatch()
            except Fenced as error:
                self.respond(409, {"error": str(error)})
            except (TypeError, ValueError, KeyError) as error:
                self.respond(400, {"error": str(error)})
            except (OSError, EOFError, HTTPException) as error:
                self.respond(503, {"error": str(error)})
            else:
                self.respond(200, value)

        do_GET = do_PUT = do_POST = serve
    return Service


class CheckpointServer(ThreadingHTTPServer):
    # Four producers can each open a data and a padding connection at once,
    # alongside catalog, status and publication requests.
    request_queue_size = 32


def main():
    topology = json.loads(Path(os.environ["IDD_TOPOLOGY_FILE"]).read_text())
    store = Store(os.environ.get("IDD_CKPT_ROOT", "/shared/ckpt"), os.environ.get("IDD_DATA_DIR", "/data"),
                  Blob(os.environ["IDD_BLOBSTORE_URL"], os.environ["IDD_BLOBSTORE_TOKEN"]),
                  lambda job, attempt: live_cohort(topology, job, attempt))
    threading.Thread(target=store.janitor, name="janitor", daemon=True).start()
    port = int(topology["io_address"].rsplit(":", 1)[1])
    CheckpointServer(("", port), handler(store)).serve_forever()


if __name__ == "__main__":
    main()
