"""Schedule the application bytes and sample their final send in native code."""
import ctypes
import http.client
import math
import os


class SendTiming(ctypes.Structure):
    _fields_ = [("armed_ns", ctypes.c_int64), ("woke_ns", ctypes.c_int64),
                ("sent_ns", ctypes.c_int64), ("cpu", ctypes.c_int)]


send_at = ctypes.CDLL(os.environ["CB_S11_DEADLINE_SEND"]).s11_timed_send
send_at.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int64, ctypes.c_int64,
                    ctypes.POINTER(SendTiming)]
send_at.restype = ctypes.c_int


def pin_cpu(cpu):
    os.sched_setaffinity(0, {cpu})


class TimedConnection(http.client.HTTPConnection):
    """Retain the standard HTTP response decoder and schedule one coalesced request."""

    pending = None

    def request_at(self, method, url, headers, body, due, clock, contact):
        timing = SendTiming()
        due_ns = clock.origin + math.ceil(due * 1_000_000)
        self.pending = (body, due_ns, timing)
        try:
            self.putrequest(method, url)
            for name, value in headers.items():
                self.putheader(name, value)
            self.endheaders()
        finally:
            self.pending = None
        sent = (timing.sent_ns - clock.origin) / 1e6
        if contact is not None:
            contact.update(scheduled_ms=due, armed_ms=(timing.armed_ns - clock.origin) / 1e6,
                           clock_woke_ms=(timing.woke_ns - clock.origin) / 1e6,
                           wire_sent_ms=sent, wire_send_cpu=timing.cpu)
        return sent

    def send(self, data):
        if self.pending is None:
            return super().send(data)
        body, due_ns, timing = self.pending
        wire = data + body
        errno = send_at(self.sock.fileno(), wire, len(wire), due_ns,
                        int(self.timeout * 1_000_000_000), ctypes.byref(timing))
        if errno != 0:
            raise OSError(errno, os.strerror(errno))
