# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import struct
import unittest
from zlib import crc32

from wrenloader.client import decode

SID = (2 << 48) | (5 << 24) | 7


def frame(samples):
    """The WSB2 body with the given (sid, tokens) pairs."""
    body = b"WSB2" + struct.pack("<I", len(samples))
    for sid, tokens in samples:
        record = struct.pack(f"<QH{len(tokens)}H", sid, len(tokens), *tokens)
        body += record + struct.pack("<I", crc32(record))
    body += b"WEND"
    return body + struct.pack("<I", crc32(body))


class FrameTest(unittest.TestCase):
    def test_decodes_samples_in_order(self):
        first, second = list(range(129)), [3] * 129
        self.assertEqual(decode(frame([(SID, first), (SID + 1, second), (SID, first)]), [SID, SID + 1, SID]),
                         [first, second, first])

    def test_rejects_every_truncated_body(self):
        data = frame([(SID, [9] * 129)])
        for size in range(len(data)):
            with self.assertRaises(ValueError):
                decode(data[:size], [SID])

    def test_rejects_every_changed_byte(self):
        data = frame([(SID, [9] * 129)])
        for n in range(len(data)):
            with self.assertRaises(ValueError):
                decode(data[:n] + bytes([data[n] ^ 1]) + data[n + 1:], [SID])

    def test_rejects_an_intact_answer_to_another_request(self):
        rows = [(SID, [9] * 129), (SID + 1, [8] * 129)]
        for answer in (rows[::-1], rows[:1], rows + rows[:1], [(SID, [9] * 129), (SID + 1, [8] * 128)]):
            with self.assertRaises(ValueError):
                decode(frame(answer), [SID, SID + 1])


if __name__ == "__main__":
    unittest.main()
