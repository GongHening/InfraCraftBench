#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import argparse
import json
from pathlib import Path
import sys
import threading

from common import Server
from controller import Controller
from node import Node
from origin import Origin


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--inventory',required=True,type=Path)
    p.add_argument('--node')
    args=p.parse_args()
    inv=json.loads(args.inventory.read_bytes())
    role=Path(sys.argv[0]).name
    if role=='bramble-origin':
        server=Server(inv['origin']['listen'],Origin(inv))
    elif role=='bramble-controller':
        server=Server(inv['controller']['listen'],Controller(inv))
    else:
        cfg=next(n for n in inv['nodes'] if n['id']==args.node)
        node=Node(cfg)
        server=Server(cfg['listen'],node)
        peer=Server(cfg['peer_listen'],node,peer=True)
        threading.Thread(target=peer.serve_forever,daemon=True).start()
        threading.Thread(target=node.report,daemon=True).start()
    server.serve_forever()


if __name__=='__main__':
    main()
