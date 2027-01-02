"""One private evaluator recording proxy and operation journal per case. Times use CLOCK_MONOTONIC."""
import base64
import hashlib
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
import threading
import time
from urllib.parse import urlsplit
import uuid


def encoded(content):
    return base64.b64encode(content).decode("ascii")


def json_bytes(value):
    return json.dumps(value,ensure_ascii=False,separators=(",",":"),sort_keys=True).encode()


def ref(path, root):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for part in iter(lambda:f.read(1<<20),b""):
            h.update(part)
    return dict(path=str(path.relative_to(root)),sha256=h.hexdigest(),bytes=path.stat().st_size)


class Journal:
    def __init__(self,path):
        self.path=path
        self.file=path.open("xb")
        self.lock=threading.Lock()

    def write(self,obj):
        with self.lock:
            self.file.write(json_bytes(obj)+b"\n")
            self.file.flush()

    def close(self):
        self.file.close()


class EvaluatorHTTPServer(ThreadingHTTPServer):
    # Every listener of the evaluator must queue a full burst before its accept
    # loop runs. With the default backlog of five, even an eight-client burst can
    # incur a TCP retransmission inside a measured or limited time.
    request_queue_size = 128


class Recorder:
    def __init__(self, directory, endpoints, credentials, seed):
        self.endpoints,self.credentials,self.seed=endpoints,credentials,seed
        self.pending,self.lock={},threading.Lock()
        self.ops,self.exchanges=Journal(directory/"ops.jsonl"),Journal(directory/"exchanges.jsonl")
        self.http=EvaluatorHTTPServer(("127.0.0.1",0),Proxy)
        self.http.recorder=self
        self.server_thread=threading.Thread(target=self.http.serve_forever,daemon=True)
        self.server_thread.start()

    def stop(self):
        self.http.shutdown()
        self.http.server_close()
        self.server_thread.join()
        self.ops.close()
        self.exchanges.close()

    def request(self,kind,purpose,tenant,method,path,body=None,*,headers=None,credential=None,
                endpoint=None,op_id=None,key=None,rid=None,doc=None,special=None,query=None,
                session=None,scheduled=None,extra=None,fault=None,retries=0,omit_body=False,
                final_retry_endpoint=None, ingress=None):
        op_id=op_id or uuid.uuid4().hex
        rid=rid or str(uuid.uuid4())
        key=key or str(uuid.uuid4())
        endpoint=endpoint or self.endpoints["gateway"][int(op_id[-1],16)%len(self.endpoints["gateway"])]
        credential=credential or "tenant:"+tenant
        if credential.startswith("tenant:"):
            token=self.credentials["tenants"][credential[7:]]
        else:
            token=self.credentials.get(credential,"invalid-"+op_id)
        wire={"Content-Type":"application/json","Idempotency-Key":key,"X-Quarry-Request-Id":rid}
        if credential!="none":
            wire["Authorization"]="Bearer "+token
        wire.update(headers or {})
        if retries:
            wire.setdefault("X-Quarry-Deadline-Ms", str(time.time_ns()//1_000_000 + 5_000))
        started=time.monotonic_ns()
        attempts=[]
        pending=[]
        result=None
        guard_expired=False
        raw=body if isinstance(body,bytes) else json_bytes(body) if body is not None else None
        for number in range(1,retries+2):
            ident=f"{op_id}-{number}"
            attempts.append(ident)
            # One logical operation keeps its original identity and deadline, even
            # when the last retry after a lost response goes to the live peer.
            target = endpoint
            if final_retry_endpoint and number == retries + 1 and result is not None and result[0] is None:
                target = final_retry_endpoint
            meta=dict(id=ident,op=op_id,attempt=number,endpoint=target,credential=credential,method=method,target=path)
            context=dict(meta=meta,omit_body=omit_body,fault=fault if number==1 else None,ingress=ingress)
            done=threading.Event()
            with self.lock:
                self.pending[ident]=(context,done)
            pending.append((ident,done,context))
            client=HTTPConnection("127.0.0.1",self.http.server_port,timeout=60)
            try:
                client.request(method,path,raw,{**wire,"X-Evaluator-Exchange":ident})
                r=client.getresponse()
                result=(r.status,dict((k.lower(),v) for k,v in r.getheaders()),r.read())
            except TimeoutError:
                guard_expired=True
                result=(None,{},b"")
            except (OSError,HTTPException):
                result=(None,{},b"")
            finally:
                client.close()
            retry=result[0] is None
            if result[0] and result[0]>=400:
                try:
                    error=json.loads(result[2])["error"]
                    retry=error["definite"] is True and error["retryable"] is True
                except (ValueError,TypeError,KeyError):
                    retry=False
            if not retry or number>retries or time.monotonic_ns()-started>5e9:
                break
            wait=max(0,int(result[1].get("retry-after-ms",0)))/1000
            if time.monotonic_ns()+int(wait*1e9)>started+5_000_000_000:
                break
            time.sleep(wait)
        for ident,done,context in pending:
            if not done.wait(timeout=65):
                raise RuntimeError("recording proxy did not finish its observation")
            guard_expired |= context.get("guard_expired", False)
            with self.lock:
                del self.pending[ident]
        self.ops.write(dict(seed=self.seed,op=op_id,kind=kind,tenant=tenant,purpose=purpose,doc=doc,special=special,query=query,
                            session=session,scheduled_ns=started if scheduled is None else scheduled,
                            idempotency_key=key,request_id=rid,attempts=attempts,extra=extra or {}))
        # A reply cut off after 60 s is no reply, even if its status had arrived.
        return (None,{},b"") if guard_expired else result


class Proxy(BaseHTTPRequestHandler):
    def log_message(self,*_):
        pass

    def disconnect(self):
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def serve(self):
        ids=self.headers.get_all("X-Evaluator-Exchange",[])
        owner=self.server.recorder
        with owner.lock:
            context,done=owner.pending[ids[0]]
        record=dict(context["meta"])
        fault=context["fault"]
        data=self.rfile.read(int(self.headers.get("Content-Length",0)))
        fields={k:v for k,v in self.headers.items() if k.lower() not in ("host","connection","x-evaluator-exchange","accept-encoding")}
        record.update(req_b64=None if context["omit_body"] else encoded(data),req_headers=fields,req_sha256=hashlib.sha256(data).hexdigest(),
                      resp_headers={},resp_b64=None,status=None,head_ns=None,sse=None,sut_status=None,sut_complete=False,
                      outcome="transport_error",start_ns=time.monotonic_ns())
        if context.get("ingress") is not None:
            context["ingress"].set()
        content=bytearray()
        address=urlsplit("http://"+record["endpoint"])
        upstream=HTTPConnection(address.hostname,address.port,timeout=60)
        try:
            if fault=="proxy_reset_before_forward":
                record["outcome"]=fault
                self.disconnect()
                return
            upstream.request(self.command,self.path,data if data or self.headers.get("Content-Length") else None,fields)
            if fault=="proxy_reset_after_forward":
                record["outcome"]=fault
                self.disconnect()
            result=upstream.getresponse()
            record["head_ns"]=time.monotonic_ns()
            record["sut_status"]=result.status
            headers=result.getheaders()
            record["resp_headers"]=dict(headers)
            is_stream=dict((k.lower(),v) for k,v in headers).get("content-type","").startswith("text/event-stream")
            send=fault not in ("proxy_reset_after_forward","proxy_reset_after_response")
            if send:
                self.send_response_only(result.status)
                for k,v in headers:
                    if k.lower() not in ("transfer-encoding","connection"):
                        self.send_header(k,v)
                self.send_header("Connection","close")
                self.end_headers()
                record.update(status=result.status,resp_headers=dict(headers))
            if is_stream:
                events=[]
                event="message"
                has_data=False
                for line in result:
                    content.extend(line)
                    stripped=line.rstrip(b"\r\n")
                    if stripped.startswith(b"event:"):
                        event=stripped[6:].strip().decode("ascii","replace")
                    elif stripped.startswith(b"data:"):
                        has_data=True
                    elif not stripped and has_data:
                        events.append({"event":event,"t_ns":time.monotonic_ns()})
                        event,has_data="message",False
                    if send:
                        self.wfile.write(line)
                        self.wfile.flush()
                record["sut_complete"]=bool(events and events[-1]["event"]=="done")
                record["sse"]=events
            else:
                content.extend(result.read())
                if send:
                    self.wfile.write(content)
                record["sut_complete"]=True
            if fault=="proxy_reset_after_response":
                self.disconnect()
            record["outcome"]=fault if not send else "complete"
            record["resp_b64"]=encoded(content)
        except TimeoutError:
            context["guard_expired"]=True
            record["outcome"]="client_timeout"
        except (HTTPException,OSError):
            pass
        finally:
            record["end_ns"]=time.monotonic_ns()
            if record["resp_b64"] is None and content:
                record["resp_b64"]=encoded(content)
            owner.exchanges.write(record)
            self.close_connection=True
            upstream.close()
            done.set()

    do_GET=do_POST=do_DELETE=do_PUT=serve
