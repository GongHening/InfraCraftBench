"""Evaluator-side monotonic streams for container runs."""
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import http.client as http_client
import os
import json
from pathlib import Path
from urllib.parse import parse_qs
import select
import socket
import struct
import threading
import time

from frames import damage_crc, parse_wsb2, query_sids
from topology import UID, sha, write

STREAMS = ("lifecycle", "audit", "exec", "tamper", "scrapes", "proxy", "resources", "writes", "commits", "probes")


def http(address, method, path, body=None, timeout=1, *, publication=None):
    """Status 0 stands for no response: refused, reset, malformed or later than the timeout."""
    conn = http_client.HTTPConnection(*address, timeout=timeout)
    try:
        conn.request(method, path, body=body)
        if publication is not None:
            publication["sent_ns"] = time.monotonic_ns()
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read(16 << 20)
    except (OSError, http_client.HTTPException):
        return 0, {}, b""
    finally:
        if publication is not None:
            publication["finished_ns"] = time.monotonic_ns()
        conn.close()


def http_large(address, path, size, timeout):
    """POST size zero bytes. A server may refuse the declared length before it reads the body, and a body
    sent after that would reset the connection and lose the answer. So wait briefly for one first."""
    conn = http_client.HTTPConnection(*address, timeout=timeout)
    try:
        conn.putrequest("POST", path)
        conn.putheader("Content-Length", str(size))
        conn.endheaders()
        # A server that stops after the permitted size leaves the last byte unread, which has the same effect.
        for part in (size - 1, 1):
            if select.select([conn.sock], [], [], 2)[0]:
                break
            conn.sock.sendall(bytes(part))
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read(1 << 20)
    except (OSError, http_client.HTTPException):
        return 0, {}, b""
    finally:
        conn.close()


class Observations:
    def __init__(self, base, spec):
        self.base, self.spec = base, spec
        self.root = base / spec["id"]
        self.root.mkdir()
        self.rows = defaultdict(list)
        self.artifacts = []
        self._lock = threading.Lock()
        self.errors = []
        self.problems = {}

    def damaged(self, message, *streams):
        """Part of these streams was not observed. Only checks that read them lose their evidence."""
        with self._lock:
            self.errors.append(message)
            for stream in streams:
                self.problems.setdefault(stream, message)

    def store(self, relative, data):
        file = self.root / relative
        write(file, data)
        return file.relative_to(self.base).as_posix()

    def add(self, stream, **fields):
        if stream != "proxy":
            fields.setdefault("at_ns", time.monotonic_ns())
        with self._lock:
            self.rows[stream].append(fields)
        return fields

    def lifecycle(self, kind, nodes=(), **detail):
        return self.add("lifecycle", kind=kind, nodes=list(nodes), detail=detail)

    def finish(self, outcome, reason):
        streams = {name: self.store(name + ".jsonl", "".join(json.dumps(row) + "\n" for row in self.rows[name]))
                   for name in STREAMS}
        return dict(id=self.spec["id"], kind=self.spec["kind"], seed=self.spec["seed"], outcome=outcome,
                    reason=reason, streams=streams, problems=self.problems, artifacts=self.artifacts)


def trainer_identity(topology, node, pid, script):
    proc = Path("/proc") / str(pid)
    before = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    exe = (proc / "exe").readlink().as_posix()
    argv = (proc / "cmdline").read_bytes().decode().rstrip("\0").split("\0")
    env = dict(item.split("=", 1) for item in (proc / "environ").read_bytes().decode().split("\0") if "=" in item)
    if pid not in topology.processes(node) or len(argv) < 2 or argv[1] != script:
        return None
    status = (proc / "status").read_text().splitlines()
    uid = next(int(line.split()[1]) for line in status if line.startswith("Uid:"))
    if uid != UID:
        return None
    script_hash = sha(proc / "root" / script.lstrip("/"))
    after = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    if before[19] != after[19]:
        return None
    ppid = int(after[1])
    return dict(node=node, pid=pid, ppid=ppid, event="exec", exe=exe, argv=argv, env=env,
                trainer=True, script_sha256=script_hash)


class AuditServer:
    def __init__(self, topology, node, obs):
        self.t, self.node, self.obs = topology, node, obs
        self.listener = socket.socket(socket.AF_UNIX)
        self.path = topology.work / node / "audit/audit.sock"
        self.path.unlink(missing_ok=True)
        fd = os.open(self.path.parent, os.O_DIRECTORY)
        try:
            self.listener.bind(f"/proc/self/fd/{fd}/{self.path.name}")
        finally:
            os.close(fd)
        self.path.chmod(0o666)
        self.listener.listen(32)
        self.listener.settimeout(.2)
        self.stop = threading.Event()
        self.handlers = []
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        while not self.stop.is_set():
            try:
                peer, _ = self.listener.accept()
            except TimeoutError:
                continue
            thread = threading.Thread(target=self.collect, args=(peer,), daemon=True)
            self.handlers.append(thread)
            thread.start()

    def collect(self, peer):
        with peer:
            pid, uid, _ = struct.unpack("3i", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            try:
                identity = trainer_identity(self.t, self.node, pid, "/opt/idd/train/train.py")
                valid = (uid == UID and identity and identity["exe"] == self.t.python_realpath
                         and identity["script_sha256"] == self.t.train_hash)
            except Exception:
                if not Path(f"/proc/{pid}").exists():
                    return  # The trainer was killed while connecting.
                valid = False
            if not valid:
                self.obs.add("tamper", node=self.node, pid=pid, kind="audit_peer_rejected",
                             detail="peer UID, cgroup, executable or workload digest mismatch")
                return
            self.obs.add("exec", **identity)
            env = identity["env"]
            with peer.makefile("rb") as stream:
                expected_seq = 0
                while line := stream.readline(65537):
                    if len(line) < 65537 and not line.endswith(b"\n"):
                        return  # SIGKILL cut the last record.
                    try:
                        if len(line) > 65536 or not line.endswith(b"\n"):
                            raise ValueError("invalid record length")
                        record = json.loads(line)
                        if (record["seq"] != expected_seq or str(record["rank"]) != env.get("RANK")
                                or str(record["W"]) != env.get("WORLD_SIZE") or record["attempt_id"] != env.get("WREN_ATTEMPT")):
                            raise ValueError("record does not match peer process")
                        if record["event"] not in ("process_start", "process_end") and type(record["step"]) is not int:
                            raise ValueError("record has no step")
                    except (ValueError, KeyError, TypeError) as error:
                        self.obs.damaged(f"invalid audit from {self.node}: {error}", "audit")
                        return
                    self.obs.add("audit", node=self.node, pid=pid, record=record)
                    expected_seq += 1

    def close(self):
        self.stop.set()
        self.thread.join()
        self.listener.close()
        self.path.unlink(missing_ok=True)
        for handler in self.handlers:
            handler.join(timeout=3)
            if handler.is_alive():
                self.obs.damaged(f"{self.node} audit peer failed to close", "audit")


class Proxy:
    """The trainer endpoints map to a bounded evaluator relay on the private bridge."""
    def __init__(self, topology, obs, gateway):
        self.t, self.obs = topology, obs
        self.impairments = None
        self.crc_fault = None
        self.slow_path = None  # the fault that holds every sample response of its workers
        self.inject_previous = obs.spec["kind"] == "revision"
        self.replaced = set()
        self.replacement_lock = threading.Lock()
        self.servers = []
        self.threads = []
        self.endpoints = {}
        for worker in (name for name in topology.ips if name.startswith("data-")):
            server = ThreadingHTTPServer((gateway, 0), self.handler(worker))
            server.daemon_threads = False
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .1}, daemon=True)
            thread.start()
            self.servers.append(server)
            self.threads.append(thread)
            self.endpoints[worker] = f"http://{gateway}:{server.server_port}"

    def old_response(self, node, worker, path, sids, current):
        if not self.inject_previous or not sids or node in self.replaced:
            return None
        params = self.obs.spec["params"]
        if parse_qs(path.partition("?")[2]).get("plan") != [params["revised"]]:
            return None
        # Obtain a real, CRC-valid A frame for exactly the same ordered IDs.
        # Only the plan header can distinguish this from an ordinary response.
        old_path = "/v1/fetch?plan=" + params["base"] + "&sids=" + ",".join(map(str, sids))
        status, headers, body = http((self.t.ips[worker], 7410), "GET", old_path, timeout=3)
        if status != 200 or headers.get("x-wren-plan") != params["base"] or body == current:
            return None
        try:
            rows = parse_wsb2(body, sids)
        except Exception:
            return None
        with self.replacement_lock:
            if node in self.replaced or not self.inject_previous:
                return None
            self.replaced.add(node)
        return headers, body, hashlib.sha256(b"".join(rows)).hexdigest()

    def corrupt_once(self, fault, node, plan, sids, body):
        if fault is None or node != fault["node"] or plan != fault["plan"]:
            return None
        target = next((i for i, sid in enumerate(sids) if sid in fault["sids"]), None)
        if target is None:
            return None
        try:
            parse_wsb2(body, sids)
        except Exception:
            return None  # Do not relabel an invalid worker response as an injected fault.
        with self.replacement_lock:
            if fault is not self.crc_fault or fault["effect"] in self.replaced:
                return None
            self.replaced.add(fault["effect"])
        return damage_crc(body, target, fault["effect"])

    def handler(self, worker):
        proxy = self

        class Relay(BaseHTTPRequestHandler):
            def setup(self):
                self.request.settimeout(8)
                super().setup()

            def log_message(self, fmt, *args):
                pass

            def response_headers(self, status, headers, body):
                expected = int(headers.get("content-length", len(body)))
                self.send_response(status)
                self.send_header("Content-Length", str(expected))
                for name in ("Content-Type", "X-Wren-Plan", "Retry-After"):
                    if name.lower() in headers:
                        self.send_header(name, headers[name.lower()])
                self.end_headers()
                return expected

            def fetch_owner(self, node, source, dest, start):
                pid = proxy.t.socket_owner(node, source, dest)
                if pid is not None:
                    return pid
                # During exit the cgroup/FD scan can lose the trainer well before
                # the kernel releases its TCP socket and the relay receives FIN.
                deadline = time.monotonic() + 0.5
                events = select.poll()
                events.register(self.connection, select.POLLRDHUP)
                while True:
                    pid = proxy.t.socket_owner(node, source, dest)
                    if pid is not None:
                        return pid
                    flags = dict(events.poll(0)).get(self.connection.fileno(), 0)
                    inodes = proxy.t.socket_inodes(node, source, dest)
                    # shutdown(SHUT_WR) also causes RDHUP. Always check the
                    # client socket table *after* observing the close event.
                    if flags & (select.POLLRDHUP | select.POLLHUP) and not inodes:
                        proxy.obs.lifecycle("fetch_cancelled", [node], worker=worker, start_ns=start,
                                            path=self.path, source_port=source[1], relay_port=dest[1],
                                            peer_events=flags, client_inodes=[], forwarded=False)
                        return None
                    if time.monotonic() >= deadline:
                        proxy.obs.damaged(f"fetch socket owner could not be resolved on {node} "
                                          f"{source} -> {dest}, peer_events={flags}, client_inodes={sorted(inodes)}",
                                          "proxy")
                        # The peer may close immediately after reading the status line. A failed
                        # response write is not a second socket inspection failure.
                        try:
                            self.send_error(503)
                        except OSError:
                            pass
                        return None
                    time.sleep(.01)

            def abandoned(self, node, source, dest):
                """Whether the trainer has closed its socket before its response is sent. It then receives nothing."""
                events = select.poll()
                events.register(self.connection, select.POLLRDHUP)
                flags = dict(events.poll(0)).get(self.connection.fileno(), 0)
                return bool(flags & (select.POLLRDHUP | select.POLLHUP | select.POLLERR)
                            and not proxy.t.socket_inodes(node, source, dest))

            def do_GET(self):
                start = time.monotonic_ns()
                node = next((name for name, ip in proxy.t.ips.items() if ip == self.client_address[0]), None)
                route = self.path.partition("?")[0]
                if node is None or not node.startswith("trainer-") or route not in ("/v1/fetch", "/healthz", "/metrics"):
                    self.send_error(404)
                    return
                # Liveness can gate both the first fetch and recovery after thaw.
                # Probe the actual worker, outside sample fault injection and accounting.
                if route != "/v1/fetch":
                    status, headers, body = http((proxy.t.ips[worker], 7410), "GET", self.path, timeout=1)
                    try:
                        if not status:
                            self.send_error(502)
                            return
                        self.response_headers(status, headers, body)
                        self.wfile.write(body)
                    except (OSError, ValueError):
                        pass
                    return
                source, dest = self.client_address, self.connection.getsockname()
                try:
                    pid = self.fetch_owner(node, source, dest, start)
                except (OSError, ValueError, IndexError) as error:
                    proxy.obs.damaged(f"fetch socket inspection failed on {node} {source} -> {dest}: {error}", "proxy")
                    pid = None
                if pid is None:
                    return
                try:
                    sids = query_sids(self.path)
                except Exception:
                    sids = []
                option, slow, crc = proxy.impairments, proxy.slow_path, proxy.crc_fault
                selected = None
                if option:
                    key = f"{proxy.obs.spec['seed']}:{node}:{worker}:{self.path}".encode()
                    draw = int.from_bytes(hashlib.sha256(key).digest()[:8], "little") % 1000
                    for effect in ("reset", "truncate", "delay"):
                        draw -= option[f"{effect}_permille"]
                        if draw < 0:
                            selected = effect
                            break
                impairment = None
                status, length, complete, records = 0, 0, False, 0
                wire_plan = token_digest = headers_ns = send_ns = fault_ns = fault_body = None
                held_ns = 0
                try:
                    if selected == "reset":
                        fault_ns = time.monotonic_ns()
                        self.connection.shutdown(socket.SHUT_RDWR)
                        impairment = "reset"
                        return
                    status, headers, body = http((proxy.t.ips[worker], 7410), "GET", self.path, timeout=3)
                    if status == 200:
                        stale = proxy.old_response(node, worker, self.path, sids, body)
                        if stale is not None:
                            impairment = "previous_plan"
                            headers, body, token_digest = stale
                        wire_plan = headers.get("x-wren-plan")
                    hold = 0
                    if selected == "delay":
                        hold, impairment = option["delay_s"], "delay"
                    elif slow and worker in slow["nodes"]:
                        hold, impairment = slow["hold_s"], "slow_path"
                    if hold:
                        fault_ns = time.monotonic_ns()
                        time.sleep(hold)
                        held_ns = time.monotonic_ns() - fault_ns
                    if self.abandoned(node, source, dest):
                        return
                    if status == 0:
                        self.send_error(502)
                        return
                    if crc and status == 200:
                        damaged = proxy.corrupt_once(crc, node, wire_plan, sids, body)
                        if damaged is not None:
                            impairment, body = crc["effect"], damaged
                            fault_body = proxy.obs.store(f"probes/{impairment}-{start}.wsb2", body)
                    # A loader may close and retry as soon as it sees the plan header. Record the
                    # start of that write only if the header block was successfully sent.
                    writing_headers = time.monotonic_ns()
                    expected = self.response_headers(status, headers, body)
                    headers_ns = writing_headers
                    sent = body[:len(body) // 2] if selected == "truncate" else body
                    send_ns = time.monotonic_ns()
                    self.wfile.write(sent)
                    length = len(sent)
                    if length < len(body):
                        impairment, fault_ns = "truncate", send_ns
                    complete = length == expected and impairment != "truncate"
                    if complete and status == 200 and impairment != "previous_plan":
                        try:
                            rows = parse_wsb2(body, sids)
                            records = len(rows)
                            if proxy.obs.spec["kind"] == "revision":
                                token_digest = hashlib.sha256(b"".join(rows)).hexdigest()
                        except Exception:
                            records = 0
                except (OSError, ValueError):
                    pass
                finally:
                    if impairment == "previous_plan" and headers_ns is None:
                        with proxy.replacement_lock:
                            proxy.replaced.discard(node)  # A later fetch must still meet the old plan.
                    if fault_body is not None and not complete:
                        with proxy.replacement_lock:
                            proxy.replaced.discard(impairment)
                    proxy.obs.add("proxy", start_ns=start, end_ns=time.monotonic_ns(), trainer_node=node, pid=pid,
                                  worker=worker, path=self.path, sids=sids, status=status, bytes=length,
                                  complete=complete, records=records, impairment=impairment,
                                  wire_plan=wire_plan, token_digest=token_digest, headers_ns=headers_ns, send_ns=send_ns,
                                  fault_ns=fault_ns, held_ns=held_ns, fault_body=fault_body)

        return Relay

    def close(self):
        for server in self.servers:
            server.shutdown()
        for thread in self.threads:
            thread.join()
        for server in self.servers:
            server.server_close()
