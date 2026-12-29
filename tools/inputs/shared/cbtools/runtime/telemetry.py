"""Private OTLP/HTTP JSON collector for the optional F2 tracing requirement."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import gzip
import io
import json
import threading
import time


class TraceCollector:
    def __init__(self,address,path):
        self.path=path
        self.lock=threading.Lock()
        self.spans=[]
        self.errors=[]
        collector=self
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args):
                pass

            def do_POST(self):
                try:
                    if self.path!='/v1/traces':
                        self.send_error(404)
                        return
                    size=int(self.headers.get('Content-Length','0'))
                    if not 0<size<=8<<20:
                        raise ValueError('OTLP body must be between 1 byte and 8 MiB')
                    raw=self.rfile.read(size)
                    if self.headers.get('Content-Encoding')=='gzip':
                        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
                            raw=stream.read((32<<20)+1)
                        if len(raw)>32<<20:
                            raise ValueError('decoded OTLP body exceeds 32 MiB')
                    doc=json.loads(raw)
                    received=time.monotonic_ns()
                    spans=[{'received_ns':received,'span':span} for resource in doc['resourceSpans']
                           for scope in resource.get('scopeSpans',[]) for span in scope.get('spans',[])]
                    with collector.lock:
                        if len(collector.spans)+len(spans)>200000:
                            raise ValueError('trace collector record limit exceeded')
                        collector.spans.extend(spans)
                        with collector.path.open('a') as stream:
                            stream.write(json.dumps({'received_ns':received,'body':doc})+'\n')
                    self.send_response(200)
                    self.send_header('Content-Type','application/json')
                    self.send_header('Content-Length','2')
                    self.end_headers()
                    self.wfile.write(b'{}')
                except (OSError,ValueError,KeyError,TypeError) as exc:
                    with collector.lock:
                        collector.errors.append(str(exc))
                    self.send_error(400)
        self.server=ThreadingHTTPServer(address,Handler)
        self.server.daemon_threads=True
        self.url=f'http://{self.server.server_address[0]}:{self.server.server_address[1]}'
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def for_tag(self,tag):
        with self.lock:
            return [item for item in self.spans if any(a.get('key')=='idd.request_id' and
                    a.get('value',{}).get('stringValue')==tag for a in item['span'].get('attributes',[]))]
