#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic public open-loop workload schedule, with no server dependencies."""
import argparse
import base64
import bisect
import json
import math
from pathlib import Path
import random


def schedule(descriptor,seed,start_ns=0):
    if descriptor['mode']!='open_loop':raise ValueError('closed-loop W arrivals require observed completions')
    rng=random.Random(seed);cdf=[];total=0.0
    for rank in range(1,descriptor['key_count']+1):total+=rank**(-descriptor['zipf_theta']);cdf.append(total)
    cumulative=[];p=0.0
    for op,weight in sorted(descriptor['mix'].items()):p+=weight;cumulative.append((p,op))
    now=0.0;index=0;rate=descriptor['rate_ops_s']
    while True:
        now+=rng.expovariate(rate)
        if now>=descriptor['window_s']:return
        u=rng.random();op=next(op for bound,op in cumulative if u<bound)
        rank=bisect.bisect_left(cdf,rng.random()*total)
        key=b'kvload00'+rank.to_bytes(8,'big')
        yield {'id':index,'scheduled_ns':start_ns+round(now*1e9),'op':op,'key':base64.b64encode(key).decode(),'value_bytes':descriptor['value_bytes']}
        index+=1

def main():
    p=argparse.ArgumentParser();p.add_argument('--descriptor',required=True,type=Path);p.add_argument('--seed',required=True,type=int);p.add_argument('--out',required=True,type=Path);a=p.parse_args();d=json.loads(a.descriptor.read_text())
    with a.out.open('w') as f:
        for o in schedule(d,a.seed):f.write(json.dumps(o,separators=(',',':'))+'\n')
if __name__=='__main__':main()
