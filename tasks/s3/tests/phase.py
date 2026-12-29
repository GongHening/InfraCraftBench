"""Synchronous observation of explicitly scoped checkpoint device transitions."""
import json
import os
import socket
import threading


DEVICE_SOCKET = "/run/idd/device.sock"
_exchange = threading.Lock()


def observe(phase, **detail):
    if not os.path.exists(DEVICE_SOCKET):
        return
    message = json.dumps({"phase": phase, **detail}).encode() + b"\n"
    # A device event can synchronously kill the whole I/O process. Let only
    # one shard thread connect at a time, so no other connection is left
    # without its message when that happens. Shard transfers stay parallel.
    with _exchange, socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(35)
        channel.connect(DEVICE_SOCKET)
        channel.sendall(message)
        reply = channel.recv(128)
    if reply == b"ENOSPC":
        raise OSError(28, os.strerror(28))
    if reply != b"OK":
        raise RuntimeError(f"checkpoint observer failed at {phase}")
