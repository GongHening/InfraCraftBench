# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import struct
import unittest

from wrenloader.client import parse_v1_frames


def frame(samples):
    out = [b"WSB1", struct.pack("<I", len(samples))]
    for sid, tokens in samples:
        out.append(struct.pack("<QH", sid, len(tokens)))
        out.append(struct.pack(f"<{len(tokens)}H", *tokens))
    return b"".join(out)


class FrameTest(unittest.TestCase):
    def test_decodes_samples_in_order(self):
        sid = (2 << 48) | (5 << 24) | 7
        data = frame([(sid, list(range(129))), (sid + 1, [3] * 129)])
        decoded = parse_v1_frames(data)
        self.assertEqual([s for s, _ in decoded], [sid, sid + 1])
        self.assertEqual(decoded[0][1][128], 128)

    def test_rejects_truncated_body(self):
        data = frame([(1, [9] * 129)])
        with self.assertRaises(ValueError):
            parse_v1_frames(data[:-1])

    def test_rejects_wrong_magic(self):
        with self.assertRaises(ValueError):
            parse_v1_frames(b"XXXX" + bytes(4))


if __name__ == "__main__":
    unittest.main()
