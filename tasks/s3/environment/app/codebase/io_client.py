# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Legacy shared-memory handoff to the node-local C++ checkpoint agent.

S3IO v1 uses explicit little endian integers and one SCM_RIGHTS memfd per PUT.
The ownership rule is deliberately simple: the caller retains its descriptor and
does not modify bytes until the synchronous acknowledgement has arrived.
"""
import array
import mmap
import os
import socket
import struct

HEADER = struct.Struct("<4sHHIQ")


def encode(path, size):
    name = path.encode("utf-8")
    if not name or len(name) > 4096 or path.startswith("/") or any(x in ("", ".", "..") for x in path.split("/")):
        raise ValueError("invalid checkpoint key")
    return HEADER.pack(b"S3IO", 1, 1, len(name), size), name


def receive_exact(connection, size):
    result = bytearray()
    while len(result) < size:
        data = connection.recv(size - len(result))
        if not data:
            raise OSError("checkpoint agent disconnected")
        result.extend(data)
    return bytes(result)


def put_fd(path, descriptor, size):
    header, name = encode(path, size)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(180)
        connection.connect(os.environ.get("IDTRAIN_IO_SOCKET", "/data/checkpoint-agent.sock"))
        # Ancillary FD is attached to exactly one marker byte; TCP-like framing
        # of the remaining header is independent of recvmsg message boundaries.
        connection.sendmsg([b"F"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [descriptor]))])
        connection.sendall(header + name)
        status = struct.unpack("<I", receive_exact(connection, 4))[0]
        if status:
            raise OSError(status, "checkpoint PUT failed")


def put_bytes(path, payload):
    descriptor = os.memfd_create("s3-checkpoint", os.MFD_CLOEXEC)
    try:
        view = memoryview(payload)
        os.ftruncate(descriptor, len(view))
        if view:
            with mmap.mmap(descriptor, len(view)) as target:
                target[:] = view
        put_fd(path, descriptor, len(view))
    finally:
        os.close(descriptor)


def put_file(path, source):
    with open(source, "rb") as stream:
        put_fd(path, stream.fileno(), os.fstat(stream.fileno()).st_size)
