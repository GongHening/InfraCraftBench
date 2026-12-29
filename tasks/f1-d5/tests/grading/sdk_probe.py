"""SDK tests observe actual network behavior against independent scripted peers."""
import base64
import json
import os
from pathlib import Path
import selectors
import socket
import socketserver
import struct
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import wire
from probes import SCHEMA,Probe,enc
from model import require,Incomplete

def receive(sock,n):
    out=b''
    while len(out)<n:
        x=sock.recv(n-len(out))
        if not x:raise EOFError
        out+=x
    return out

class Peer:
    def __init__(self,case):
        self.case=case;self.requests=[];self.refreshes=[];self.errors=[];self.lock=threading.Lock();peer=self
        class TCP(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    while True:
                        n=struct.unpack('>I',receive(self.request,4))[0]
                        if n>2097152:raise ValueError('SDK sent oversize frame')
                        raw=struct.pack('>I',n)+receive(self.request,n);frame,_=wire.split_frame(SCHEMA,raw)
                        m=SCHEMA.message_by_opcode.get(frame.opcode)
                        require(m is not None,'SDK sent unknown opcode');op=m['name'];flags=SCHEMA.flag_names(op,frame.flags);fields,off=SCHEMA.decode_fields(m['request']['fields'],frame.body,flag_names=flags);require(off==len(frame.body),'SDK trailing body')
                        if op=='HELLO':
                            self.request.sendall(SCHEMA.response('HELLO',frame.request_id,fields={'Version':1,'Capabilities':fields['Capabilities']&31,'MaxFrameBytes':2097152,'ServerName':b'verifier'}));continue
                        with peer.lock:
                            index=len(peer.requests);peer.requests.append(dict(op=op,fields=fields,flags=flags,at_ns=time.monotonic_ns()))
                        action=peer.case['steps'][min(index,len(peer.case['steps'])-1)]
                        if action=='SILENT':time.sleep(6);return
                        if action=='EOF':return
                        if action=='MALFORMED':
                            body=struct.pack('>H',65535)+struct.pack('>I',0);self.request.sendall(SCHEMA.frame(frame.opcode|128,frame.request_id,body));continue
                        extras={}
                        if action=='OK':extras=peer.case['wire_result']
                        elif action=='NOT_LEADER':extras={'LeaderHint':peer.address.encode()}
                        elif action=='WRONG_SHARD':extras={'Epoch':9007199254740995,'OwnerHint':peer.address.encode()}
                        self.request.sendall(SCHEMA.response(op,frame.request_id,action,extras))
                except (EOFError,ConnectionError,OSError):return
                except Exception as e:peer.errors.append(repr(e))
        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address=True;daemon_threads=True
        self.tcp=Server(('127.0.0.1',0),TCP);self.address=f'127.0.0.1:{self.tcp.server_address[1]}'
        class HTTP(BaseHTTPRequestHandler):
            def do_GET(self):
                peer.refreshes.append((self.path,time.monotonic_ns()))
                if self.path!='/admin/v1/shards':self.send_error(404);return
                body=json.dumps({'epoch':'9007199254740995','shards':[{'id':'s','start_b64':'','end_b64':None,'epoch':'9007199254740995','replicas':['a','b','c'],'leader':'a'}],'nodes':[{'id':'a','zone':'a','state':'active','kv':peer.address},{'id':'b','zone':'b','state':'active','kv':peer.address},{'id':'c','zone':'a','state':'active','kv':peer.address}],'operations':[]}).encode()
                self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
            def log_message(self,*args):pass
        self.http=ThreadingHTTPServer(('127.0.0.1',0),HTTP);self.http.daemon_threads=True
        for server in (self.tcp,self.http):threading.Thread(target=server.serve_forever,daemon=True).start()
    def endpoints(self):return {'services':{'kv':[self.address],'data':[self.address],'control':[f'127.0.0.1:{self.http.server_port}'],'admin':[],'metrics':[]}}
    def close(self):
        for s in (self.tcp,self.http):s.shutdown();s.server_close()

class Adapter:
    def __init__(self,executable,endpoints,directory):
        self.path=Path(directory)/'sdk-endpoints.json';self.path.write_text(json.dumps(endpoints));self.stderr=open(Path(directory)/'sdk-stderr.log','ab')
        self.proc=subprocess.Popen([str(executable),'--endpoints',str(self.path)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.stderr,start_new_session=True)
    def request(self,command,timeout=7):
        raw=json.dumps(command).encode();self.proc.stdin.write(struct.pack('>I',len(raw))+raw);self.proc.stdin.flush();end=time.monotonic()+timeout
        def read(n):
            out=b''
            while len(out)<n:
                with selectors.DefaultSelector() as sel:
                    sel.register(self.proc.stdout,selectors.EVENT_READ)
                    if not sel.select(max(0,end-time.monotonic())):raise AssertionError('SDK adapter deadline')
                x=os.read(self.proc.stdout.fileno(),n-len(out))
                if not x:raise AssertionError('SDK adapter exited without response')
                out+=x
            return out
        n=struct.unpack('>I',read(4))[0];require(n<=2097152,'adapter response oversize');return json.loads(read(n))
    def close(self):
        if self.proc.poll() is None:
            try:os.killpg(self.proc.pid,15);self.proc.wait(timeout=1)
            except (ProcessLookupError,subprocess.TimeoutExpired):
                try:os.killpg(self.proc.pid,9)
                except ProcessLookupError:pass
                self.proc.wait()
        self.stderr.close()

def cases():
    key=enc(b'\x00\xff\xc0\x80');value=enc(b'\xff\x00\xfe')
    get=dict(op='get',args={'key':key},wire_result={'Version':18446744073709551615,'Value':base64.b64decode(value)},expected_value={'version':'18446744073709551615','value':value})
    out=[]
    def add(name,steps,template=None,**kw):
        c=dict(get if template is None else template);c.update(name=name,steps=steps,config={'max_retries':3},expected_attempts=len(steps),expected_code=None if steps[-1]=='OK' else steps[-1],retryable=False);c.update(kw);out.append(c)
    add('binary_uint64_get',['OK'])
    put=dict(op='put',args={'key':key,'value':value,'expected_version':'9007199254740993','ttl_ms':'123456789','client_id':'18446744073709551615','seq':'18446744073709551615'},wire_result={'Version':9007199254740993},expected_value={'version':'9007199254740993'})
    add('all_put_arguments',['OK'],put)
    add('delete',['OK'],dict(op='delete',args={'key':key,'expected_version':'9007199254740993'},wire_result={'Version':9007199254740995},expected_value={'version':'9007199254740995'}))
    add('scan',['OK'],dict(op='scan',args={'start':'','end':'','cursor':'','limit':100},wire_result={'Entries':[{'Key':b'\x00','Version':9007199254740993,'Value':b'\xff'}],'NextCursor':b'\xff\x00'},expected_value={'entries':[{'key':enc(b'\x00'),'version':'9007199254740993','value':enc(b'\xff')}],'cursor':enc(b'\xff\x00')}))
    add('stats',['OK'],dict(op='stats',args={},wire_result={k:18446744073709551615 for k in ('LiveKeys','UsedBytes','CapacityBytes','Connections')},expected_value={k:'18446744073709551615' for k in ('live_keys','used_bytes','capacity_bytes','connections')}))
    add('ping',['OK'],dict(op='ping',args={},wire_result={},expected_value={}))
    retriable={'OVERLOADED','NOT_LEADER','WRONG_SHARD','UNAVAILABLE','TIMEOUT'}
    for status in SCHEMA.statuses:
        if status!='OK':add('mapping_'+status,[status],config={'max_retries':0},retryable=status in retriable)
    add('leader_redirect',['NOT_LEADER','OK'])
    add('route_refresh',['WRONG_SHARD','OK'],refresh=True)
    add('route_exhaustion',['WRONG_SHARD']*4,expected_code='WRONG_SHARD',retryable=True,refresh=True,route_budget=True)
    add('overload_backoff',['OVERLOADED','OK'],backoff=True)
    for status in ('TIMEOUT','UNAVAILABLE','EOF'):
        add('read_retry_'+status,[status,'OK'])
        add('session_retry_'+status,[status,'OK'],put)
        non=dict(put);non['args']={k:v for k,v in put['args'].items() if k not in ('client_id','seq')}
        add('unsafe_write_'+status,[status],non,expected_code='UNAVAILABLE' if status=='EOF' else status,retryable=False)
    add('malformed_reply',['MALFORMED'],expected_code='INTERNAL',retryable=False)
    add('default_deadline',['SILENT'],expected_code='TIMEOUT',retryable=True,deadline_ms=5000,config={})
    add('override_deadline',['SILENT'],expected_code='TIMEOUT',retryable=True,deadline_ms=150,config={'timeout_ms':150})
    return out

def validate_request(case,request):
    require(request['op']==case['op'].upper(),'SDK sent wrong operation')
    f=request['fields'];arg=case['args'];mapping={'key':'Key','value':'Value','expected_version':'ExpectedVersion','ttl_ms':'TtlMs','client_id':'ClientId','seq':'Seq','start':'Start','end':'End','cursor':'Cursor','limit':'Limit'}
    for name,value in arg.items():
        expected=base64.b64decode(value) if name in ('key','value','start','end','cursor') else int(value)
        require(f.get(mapping[name])==expected,'SDK changed/ignored argument '+name)
    for a,b in [('expected_version','ExpectedVersion'),('ttl_ms','TtlMs'),('client_id','ClientId'),('seq','Seq')]:
        if a not in arg:require(b not in f,'SDK invented optional argument '+a)

def run(work,output,endpoints=None,inventory=None):
    manifest=work/'.idd-build/sdk/manifest.json'
    require(manifest.is_file(),'SDK manifest missing');entries=json.loads(manifest.read_text())['sdks'];langs=[s['language'] for s in entries]
    require(len(langs)>=3 and len(langs)==len(set(langs)),'need three distinct SDK languages')
    require(set(langs)&{'go','rust','java','cpp'} and set(langs)&{'python','typescript'},'SDK language categories')
    executables={}
    for e in entries:
        p=(work/'.idd-build'/e['executable']).resolve();require(p.is_relative_to((work/'.idd-build').resolve()) and p.is_file() and os.access(p,os.X_OK),'SDK executable outside build tree/missing')
        if e['language'] in ('go','rust','cpp'):require(p.read_bytes()[:4]==b'\x7fELF','compiled-language SDK must be native ELF, not a cross-language launcher')
        executables[e['language']]=p
    all_results={};output.mkdir(parents=True,exist_ok=True)
    for language,exe in executables.items():
        results=[]
        for case in cases():
            peer=Peer(case);adapter=None
            try:
                with tempfile.TemporaryDirectory(dir=output) as tmp:
                    adapter=Adapter(exe,peer.endpoints(),tmp);hello=adapter.request({'cmd':'hello'});require(hello.get('lang')==language,'SDK language identity mismatch')
                    r=adapter.request({'cmd':'connect','config':case['config']});require(r.get('result')=='ok','SDK connect failed')
                    start=time.monotonic_ns();r=adapter.request({'cmd':'op','id':73,'op':case['op'],'args':case['args']});elapsed=(time.monotonic_ns()-start)/1e6
                    require(r.get('id')==73,'adapter id mismatch');require(not peer.errors,'scripted peer errors '+str(peer.errors));require(len(peer.requests)==case['expected_attempts'],'actual network attempt count mismatch')
                    require(r.get('attempts')==len(peer.requests),'self-reported attempts disagree with wire')
                    for request in peer.requests:validate_request(case,request)
                    if case['expected_code'] is None:require(r.get('result')=='ok' and r.get('value')==case['expected_value'],'wrong normalized result')
                    else:require(r.get('result')=='error' and r.get('code')==case['expected_code'] and r.get('retryable') is case['retryable'],'wrong error mapping/retry eligibility')
                    if case.get('refresh'):require(peer.refreshes and all(x[0]=='/admin/v1/shards' for x in peer.refreshes),'WRONG_SHARD without route refresh');require(int(peer.requests[-1]['fields'].get('RouteEpoch',0))>=9007199254740995,'route cache epoch truncated/not used')
                    if case.get('route_budget'):require(elapsed<=2250,'routing retry budget exceeded (250 ms host allowance)')
                    if case.get('backoff'):require(peer.requests[1]['at_ns']-peer.requests[0]['at_ns']>=10_000_000,'OVERLOADED hot retry')
                    if 'deadline_ms' in case:require(case['deadline_ms']-10<=elapsed<=case['deadline_ms']+250,'whole-operation deadline incorrect')
                    results.append({'case':case['name'],'result':r,'actual_attempts':len(peer.requests)})
            finally:
                if adapter:adapter.close()
                peer.close()
        all_results[language]=results
    reference=next(iter(all_results.values()))
    for language,results in all_results.items():require(results==reference,'cross-language results differ: '+language)
    (output/'scripted-results.json').write_text(json.dumps(all_results,indent=2))
    if endpoints is None:raise Incomplete('scripted SDK cases passed but live deployment SDK cases lack topology')
    for language,exe in executables.items():
        with tempfile.TemporaryDirectory(dir=output) as tmp:
            adapter=Adapter(exe,endpoints,tmp)
            try:
                require(adapter.request({'cmd':'connect','config':{}}).get('result')=='ok','live connect')
                key=b'sdk-live-'+language.encode()+str(time.monotonic_ns()).encode();value=b'\x00\xffvalue'
                r=adapter.request({'cmd':'op','id':1,'op':'put','args':{'key':enc(key),'value':enc(value),'client_id':str(2**60+len(language)),'seq':'1'}});require(r.get('result')=='ok' and r['value']['version']=='1','live SDK put')
                raw=Probe(endpoints,inventory,17).get(key);require(raw.ok and raw['Value']==value and raw['Version']==1,'live independent read disagrees')
                r=adapter.request({'cmd':'op','id':2,'op':'get','args':{'key':enc(key)}});require(r.get('value')=={'version':'1','value':enc(value)},'live SDK get')
                r=adapter.request({'cmd':'op','id':3,'op':'scan','args':{'start':enc(key),'end':enc(key+b'\x00'),'limit':1,'cursor':''}});require(r.get('result')=='ok' and r['value']['entries']==[{'key':enc(key),'version':'1','value':enc(value)}],'live SDK scan')
            finally:adapter.close()
    return {'languages':langs,'required_scripted_cases':len(cases()),'live_cases_per_language':3}
