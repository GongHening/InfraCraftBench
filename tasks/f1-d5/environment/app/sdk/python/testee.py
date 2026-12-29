#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Framed testee adapter and direct Python transport. Routing/retries remain work."""
import argparse
import base64
import json
from pathlib import Path
import struct
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'support'))
import kvp

def exact(n):
    data=b''
    while len(data)<n:
        chunk=sys.stdin.buffer.read(n-len(data))
        if not chunk:raise EOFError
        data+=chunk
    return data

def frame(value):
    b=json.dumps(value,separators=(',',':')).encode();sys.stdout.buffer.write(struct.pack('>I',len(b))+b);sys.stdout.buffer.flush()

def normalize(value):
    if isinstance(value,bytes):return base64.b64encode(value).decode()
    if type(value) is int:return str(value)
    if isinstance(value,list):return [normalize(x) for x in value]
    if isinstance(value,dict):return {k:normalize(v) for k,v in value.items()}
    return value

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--endpoints',required=True);a=ap.parse_args()
    endpoints=json.loads(Path(a.endpoints).read_text());conn=None
    schema=kvp.Schema.load(Path(__file__).resolve().parents[2]/'task/interfaces/kvp.json')
    while True:
        try:
            n=struct.unpack('>I',exact(4))[0]
            if n>2097152:raise ValueError('oversized adapter frame')
            cmd=json.loads(exact(n)); kind=cmd['cmd']
        except EOFError:break
        try:
            if kind=='hello':out={'lang':'python','sdk_version':'0.0.0-starter','optional_features':[]}
            elif kind=='connect':
                cfg=cmd.get('config',{});eps=cfg.get('endpoints',endpoints)
                conn=kvp.connect(schema,eps['services']['kv'][0],timeout=cfg.get('timeout_ms',5000)/1000)
                out={'result':'ok'}
            elif kind in ('close','bye'):
                if conn:conn.close();conn=None
                out={'result':'ok'}
            elif kind=='op':
                # This explicit failure prevents this partial adapter implying full SDK conformance.
                raise NotImplementedError('Implement typed operation API, session retry and epoch-aware routing; kvp.Conn provides transport.')
            else:raise ValueError('unknown command')
        except Exception as e:out={'id':cmd.get('id'),'result':'runtime_error','detail':str(e)}
        frame(out)
        if kind=='bye':break

if __name__=='__main__':main()
