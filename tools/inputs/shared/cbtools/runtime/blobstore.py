"""Read-only, per-run random weight store with ranges, rate limits and observable faults."""
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import threading
import time


def create_weights(root, params, depth):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    index_path = root/'index.json'
    if index_path.exists():
        return json.loads(index_path.read_text())
    index, manifests = {}, []
    platform = params['platform']
    releases = list(platform['base_models']) + (platform['releases'] if depth >= 6 else [])
    shapes = [(f"models/{m['id']}", m['id'], None,
               [(f'weights-{i:04d}.bin', size << 20) for i,size in enumerate(m['files'])]) for m in releases]
    for adapter in platform['adapters']['names']:
        versions = platform.get('adapter_versions', {}).get(adapter, ['v1']) if depth >= 6 else ['v1']
        shapes.extend((f'adapters/sim-7b-v1/{adapter}/{version}', f'{adapter}-{version}', 'sim-7b-v1',
                       [('adapter-0000.bin', platform['adapters']['file_mib'] << 20)]) for version in versions)
    for prefix, release, base, files in shapes:
        directory = root/prefix
        directory.mkdir(parents=True, exist_ok=True)
        manifest = dict(base=base, kind='adapter' if base else 'model', release=release, files=[], total_bytes=0)
        for name, size in files:
            digest = hashlib.sha256()
            with (directory/name).open('wb') as out:
                remaining = size
                while remaining:
                    data = secrets.token_bytes(min(1 << 20, remaining))
                    out.write(data)
                    digest.update(data)
                    remaining -= len(data)
            entry = dict(bytes=size, name=name, sha256=digest.hexdigest())
            manifest['files'].append(entry)
            manifest['total_bytes'] += size
            index[f'{prefix}/{name}'] = dict(bytes=size, sha256=entry['sha256'])
        raw = json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()
        (directory/'MANIFEST.json').write_bytes(raw)
        index[f'{prefix}/MANIFEST.json'] = dict(bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
        manifests.append(raw.decode())
    (root/'manifests.jsonl').write_text('\n'.join(manifests)+'\n')
    temporary = root/'index.json.tmp'
    temporary.write_text(json.dumps(index,sort_keys=True))
    temporary.replace(index_path)
    return index


class BlobStore:
    def __init__(self, root, address, token, log):
        self.root, self.token, self.log = Path(root), token, Path(log)
        self.index = json.loads((self.root/'index.json').read_text())
        self.lock, self.slots = threading.RLock(), threading.BoundedSemaphore(64)
        self.active = 0
        self.events, self.faults = [], []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def log_message(self, *_):
                pass
            def do_GET(self):
                owner.serve(self)
            def do_HEAD(self):
                owner.serve(self)
            def do_PUT(self):
                owner.error(self, 403, 'read_only')
            do_DELETE = do_PUT

        self.server = ThreadingHTTPServer(address, Handler)
        self.server.daemon_threads = True
        self.url = f'http://{address[0]}:{self.server.server_port}'
        self.thread = threading.Thread(target=self.server.serve_forever,daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def inject(self, kind, duration, factor=4):
        if kind not in ('slow','errors','unavailable'):
            raise ValueError(f'unknown BlobStore fault: {kind}')
        event = {'kind':kind, 'start_ns':time.monotonic_ns(), 'end_ns':time.monotonic_ns()+int(duration*1e9),
                 'factor':factor, 'effects':0}
        with self.lock:
            self.faults.append(event)
        return event

    def _fault(self):
        now = time.monotonic_ns()
        with self.lock:
            live = [f for f in self.faults if f['start_ns'] <= now < f['end_ns']]
            if live:
                live[-1]['effects'] += 1
                return live[-1]
        return None

    def error(self, handler, status, code, headers=()):
        body = json.dumps({'error':{'code':code,'message':code}}).encode()
        handler.send_response(status)
        for k,v in headers:
            handler.send_header(k,v)
        handler.send_header('Content-Type','application/json')
        handler.send_header('Content-Length',str(len(body)))
        handler.send_header('Connection','close')
        handler.end_headers()
        handler.close_connection = True
        if handler.command != 'HEAD':
            handler.wfile.write(body)

    def serve(self, handler):
        if handler.headers.get_all('Authorization',[]) != ['Bearer '+self.token]:
            return self.error(handler,401,'unauthorized',[('WWW-Authenticate','Bearer')])
        key = handler.path.lstrip('/')
        if key not in self.index:
            return self.error(handler,404,'not_found')
        entry, start, stop = self.index[key], 0, self.index[key]['bytes']
        range_header = handler.headers.get('Range')
        if range_header is not None:
            match = re.fullmatch(r'bytes=(\d+)-(\d*)',range_header)
            if match:
                start = int(match[1])
                stop = int(match[2])+1 if match[2] else stop
            if not match or not 0 <= start < stop <= entry['bytes']:
                return self.error(handler,416,'invalid_range',[('Content-Range',f"bytes */{entry['bytes']}")])
        with self.slots:
            fault = self._fault()
            if fault and fault['kind']=='unavailable':
                handler.close_connection = True
                handler.connection.close()
                return
            if fault and fault['kind']=='errors':
                return self.error(handler,503,'injected_unavailable')
            event = {'t_mono_ns':time.monotonic_ns(),'key':key,'range':[start,stop], 'method':handler.command,'bytes_sent':0}
            with self.lock:
                self.events.append(event)
                self.active += 1
            try:
                handler.send_response(206 if range_header else 200)
                handler.send_header('Content-Length',str(stop-start))
                handler.send_header('ETag',f'"sha256-{entry["sha256"]}"')
                handler.send_header('Accept-Ranges','bytes')
                if range_header:
                    handler.send_header('Content-Range',f'bytes {start}-{stop-1}/{entry["bytes"]}')
                handler.end_headers()
                if handler.command=='HEAD':
                    return
                with (self.root/key).open('rb') as source:
                    source.seek(start)
                    left = stop-start
                    while left:
                        begun = time.monotonic()
                        fault = self._fault()
                        if fault and fault['kind']=='unavailable':
                            handler.close_connection = True
                            return
                        data = source.read(min(65536,left))
                        with self.lock:
                            rate = min(100e6,400e6/max(1,self.active))
                        if fault and fault['kind']=='slow':
                            rate /= fault['factor']
                        time.sleep(max(0,len(data)/rate-(time.monotonic()-begun)))
                        handler.wfile.write(data)
                        left -= len(data)
                        event['bytes_sent'] += len(data)
            except (BrokenPipeError, ConnectionResetError):
                event['disconnected'] = True
            finally:
                with self.lock:
                    self.active -= 1
                    event['end_ns'] = time.monotonic_ns()
                    with self.log.open('a') as out:
                        out.write(json.dumps(event)+'\n')
