# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Map listening TCP sockets in a node network to one service's PID namespace."""
import json
import os
from pathlib import Path


def listener_ports(proc):
    sockets = set()
    for process in proc.glob("[0-9]*"):
        try:
            for fd in (process / "fd").iterdir():
                try:
                    sockets.add(os.readlink(fd))
                except OSError:
                    continue
        except OSError:
            continue
    ports = set()
    for protocol in ("tcp", "tcp6"):
        table = proc / "net" / protocol
        if table.exists():
            for line in table.read_text().splitlines()[1:]:
                fields = line.split()
                if fields[3] == "0A" and f"socket:[{fields[9]}]" in sockets:
                    ports.add(int(fields[1].split(":")[1], 16))
    return sorted(ports)


if __name__ == "__main__":
    print(json.dumps(listener_ports(Path("/proc"))))
