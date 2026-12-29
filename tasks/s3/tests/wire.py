"""Reduce Ethernet/IP/TCP headers captured among isolated worker containers."""
import collections
import socket
import struct


def traffic(path):
    sizes = collections.Counter()
    count = 0
    with path.open("rb") as stream:
        magic = stream.read(4)
        encoding = {
            b"\xd4\xc3\xb2\xa1": "<",
            b"\x4d\x3c\xb2\xa1": "<",
            b"\xa1\xb2\xc3\xd4": ">",
            b"\xa1\xb2\x3c\x4d": ">",
        }[magic]
        version, minor, _, _, snap, link = struct.unpack(encoding + "HHiiII", stream.read(20))
        if (version, minor, link) != (2, 4, 1):
            raise ValueError(f"{path}: unsupported capture link type")
        while raw := stream.read(16):
            _, _, capture, size = struct.unpack(encoding + "IIII", raw)
            frame = stream.read(capture)
            if frame[12:14] != b"\x08\x00" or len(frame) < 54:
                continue
            ihl = (frame[14] & 15) * 4
            if len(frame) < 14 + ihl + 20 or frame[23] != 6:
                continue
            tcp_len = (frame[14+ihl+12] >> 4) * 4
            ipv4_len = int.from_bytes(frame[16:18], "big")
            send = socket.inet_ntoa(frame[26:30])
            receive = socket.inet_ntoa(frame[30:34])
            sizes[send, receive] += max(0, min(ipv4_len, size-14) - ihl - tcp_len)
            count += 1
    return sizes, count
