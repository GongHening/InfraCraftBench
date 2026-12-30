# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Client of the device observation protocol in task/interfaces/single-host.md."""
import errno
import json
import os
import socket
import threading

DEVICE_SOCKET = "/run/idd/device.sock"
_exchange = threading.Lock()


def observe(phase, **detail):
    """Report one storage boundary and wait until the operation may go on."""
    if not os.path.exists(DEVICE_SOCKET):
        return
    message = json.dumps({"phase": phase, **detail}).encode() + b"\n"
    # The peer may kill this process at any boundary. With one connection at a
    # time, no other one can then be left open without its message.
    with _exchange, socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(35)
        channel.connect(DEVICE_SOCKET)
        channel.sendall(message)
        reply = channel.recv(128)
    if reply == b"ENOSPC":
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
    if reply != b"OK":
        raise RuntimeError("checkpoint observation failed at " + phase)
