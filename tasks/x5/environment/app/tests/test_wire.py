# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Contract tests of the supplied Python SDK wire and error layers (they pass on the starter)."""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "codebase" / "sdk" / "python"))
from twinlake import errors, wire  # noqa: E402


def route_document(**overrides):
    document = {"format": "twl-routes-v1", "epoch": "9007199254740993", "primary": "east", "issued_by": "west",
                "ttl_ms": 800,
                "regions": {"east": {"api": ["http://127.0.0.1:1"], "healthy": True, "accepting_writes": True},
                            "west": {"api": ["http://127.0.0.1:2"], "healthy": True, "accepting_writes": False}},
                "aliases": {"prod-small": {"east": {"ref": "chat-small@1", "weight": 70, "serving": True},
                                           "west": {"ref": "chat-small@1", "weight": 30, "serving": True}}}}
    document.update(overrides)
    return document


class WireTest(unittest.TestCase):
    def test_u64_exact_above_2_53(self):
        self.assertNotEqual(wire.parse_u64("9007199254740993"), wire.parse_u64("9007199254740992"))
        self.assertEqual(wire.parse_u64("18446744073709551615"), 2 ** 64 - 1)

    def test_u64_rejects_noncanonical(self):
        for text in ("01", "-1", "1.0", "18446744073709551616", "", " 1"):
            with self.assertRaises(ValueError):
                wire.parse_u64(text)
        with self.assertRaises(ValueError):
            wire.parse_u64(5)

    def test_route_document(self):
        document = wire.parse_route_document(route_document())
        self.assertEqual(document.epoch, 9007199254740993)
        self.assertEqual(document.aliases["prod-small"]["east"].weight, 70)
        self.assertEqual(document.region_of("http://127.0.0.1:2/api/v1/usage"), "west")

    def test_route_document_rejects_bad_ttl_and_epoch(self):
        with self.assertRaises(ValueError):
            wire.parse_route_document(route_document(ttl_ms=100))
        with self.assertRaises(ValueError):
            wire.parse_route_document(route_document(epoch="0"))
        with self.assertRaises(ValueError):
            wire.parse_route_document(route_document(epoch=7))


class ErrorTest(unittest.TestCase):
    def body(self, **error):
        return json.dumps({"error": error}).encode()

    def test_region_not_primary(self):
        error = errors.from_response(421, {"x-geo-region": "east"}, self.body(
            code="REGION_NOT_PRIMARY", message="m", definite=True, retryable=True, region="east",
            epoch="18446744073709551614", primary="west"), "east")
        self.assertEqual((error.code, error.definite, error.retryable, error.epoch),
                         ("REGION_NOT_PRIMARY", True, True, "18446744073709551614"))
        self.assertEqual(error.extra["primary"], "west")

    def test_classification_must_match_contract(self):
        error = errors.from_response(503, {}, self.body(code="UNAVAILABLE", message="m", definite=True,
                                                        retryable=True), "west")
        self.assertEqual(error.code, "UNEXPECTED_RESPONSE")

    def test_unknown_body(self):
        error = errors.from_response(500, {"x-geo-epoch": "3"}, b"<html>", "east")
        self.assertEqual((error.code, error.http_status, error.epoch), ("UNEXPECTED_RESPONSE", 500, "3"))


if __name__ == "__main__":
    unittest.main()
