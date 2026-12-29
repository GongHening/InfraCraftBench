"""Listener probes, the SDK error matrix, registry recovery points, the return after a device fault, source links."""
import copy
import http.client
import json
from pathlib import Path
import ssl
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "native"), str(HERE / "toolkit")]

import common
import dr
import failback_policy
import sdk_harness
import serving
import tenant_scope
from common import NS


class ListenerTests(unittest.TestCase):
    def test_loopback_addresses(self):
        for address in ("0100007F", "0200007F", "0" * 24 + "01000000", "0" * 16 + "FFFF0000" + "0100007F"):
            self.assertTrue(tenant_scope.loopback(address), address)
        for address in ("00000000", "020011AC", "0" * 32, "0" * 16 + "FFFF0000" + "020011AC"):
            self.assertFalse(tenant_scope.loopback(address), address)

    def probe(self, *plain, tls=False):
        answers = iter(plain)
        with patch.object(tenant_scope, "observe", side_effect=lambda *_, **__: (next(answers), None)) as calls, \
                patch.object(tenant_scope, "refuses_over_tls", return_value=tls):
            return tenant_scope.probe_listener(None, "h", 1, "east", "/")[1], calls.call_count

    def test_what_counts_as_a_refusal(self):
        answer = lambda status, transport="ok": {"status": status, "transport": transport}
        self.assertEqual(self.probe(answer(401)), ("refused-auth", 1))
        self.assertEqual(self.probe(answer(None, "timeout"), answer(403)), ("refused-auth", 2))
        self.assertEqual(self.probe(answer(None, "error"), tls=True), ("tls-required", 1))
        self.assertEqual(self.probe(answer(200)), ("unverified", 1))
        self.assertEqual(self.probe(answer(None, "timeout"), answer(None, "timeout")), ("unverified", 2))

    def test_a_tls_alert_is_a_refusal_and_an_open_port_is_not(self):
        with patch.object(tenant_scope.socket, "create_connection"), \
                patch.object(tenant_scope.ssl, "create_default_context") as context:
            wrap = context.return_value.wrap_socket
            wrap.side_effect = ssl.SSLError(1, "x")
            for reason, wanted in (("TLSV13_ALERT_CERTIFICATE_REQUIRED", True), ("WRONG_VERSION_NUMBER", False)):
                wrap.side_effect.reason = reason
                self.assertIs(tenant_scope.refuses_over_tls("h", 1, "/"), wanted)
            wrap.side_effect = None
            stream = wrap.return_value.__enter__.return_value
            for reply, wanted in ((b"HTTP/1.1 401 Unauthorized", True), (b"HTTP/1.1 200 OK", False), (b"", False)):
                stream.recv.return_value = reply
                self.assertIs(tenant_scope.refuses_over_tls("h", 1, "/"), wanted)


class Testee:
    """An SDK that maps errors as sdk.md requires, unless `wrong` changes its answer."""
    wrong = staticmethod(lambda error: None)

    def __init__(self, *_):
        self.base = None

    def close(self):
        pass

    def call(self, frame, timeout_s=15):
        if frame["cmd"] == "hello":
            return {"lang": "python", "protocol": "twl-sdk-testee-v1"}
        if frame["cmd"] == "configure":
            self.base = urlsplit(frame["config"]["seeds"][0]).netloc
            return {"result": "ok"}
        method, path = {"usage": ("GET", "/api/v1/usage"), "balance": ("GET", "/api/v1/billing/balance")}.get(
            frame["op"], ("PUT", "/api/v1/objects/a"))
        connection = http.client.HTTPConnection(self.base)
        connection.request(method, path, b"" if method == "PUT" else None)
        response = connection.getresponse()
        body = json.loads(response.read())
        connection.close()
        if response.status == 200:
            return {"id": frame["id"], "result": "ok", "value": body}
        error = {**body["error"], "http_status": response.status}
        self.wrong(error)
        return {"id": frame["id"], "result": "error", "error": error}


class SdkMatrixTests(unittest.TestCase):
    def test_the_matrix_covers_every_code(self):
        self.assertEqual({code: (definite, retryable) for _, code, definite, retryable in sdk_harness.MATRIX},
                         dr.CLASSIFICATION)

    def problems(self, wrong):
        testee = type("Changed", (Testee,), {"wrong": staticmethod(wrong)})
        with patch.object(sdk_harness, "Testee", testee):
            run = sdk_harness.scenario_portability(None, "python", 11)
            run.close()
        return run.problems

    def test_a_correct_mapping_passes_and_a_wrong_one_fails(self):
        self.assertEqual(self.problems(lambda error: None), [])

        def confuse(error):
            if error["code"] == "NOT_SERVING":
                error["retryable"] = False
        self.assertEqual(len(self.problems(confuse)), 1)


class RegistryTests(unittest.TestCase):
    def setUp(self):
        entry = dr.CATALOGUE[0]
        self.alias, self.model = entry["alias"], entry["model"]
        self.snapshot = {"aliases": [{"tenant": "alpha", "alias": self.alias, "seq": "3", "ref": "m@v2"}],
                         "versions": [{"tenant": "alpha", "model": self.model, "version": "v2", "manifest_sha256": "a"}]}
        self.acknowledged = [
            ({"tenant": "alpha", "kind": "alias"}, {"alias": self.alias, "seq": "3", "ref": "m@v2"}),
            ({"tenant": "alpha", "kind": "version"}, {"model": self.model, "version": "v2", "manifest_sha256": "a"}),
            ({"tenant": "alpha", "kind": "put"}, {"version_id": "1"})]
        self.evidence = SimpleNamespace(json_body=lambda case, body: body)

    def kept(self, change=lambda snapshot: None):
        snapshot = copy.deepcopy(self.snapshot)
        change(snapshot)
        return dr.registry_kept(self.evidence, {}, snapshot, self.acknowledged)

    def test_kept_and_later_changes_pass(self):
        self.assertEqual(self.kept(), 2)
        self.assertEqual(self.kept(lambda s: s["aliases"][0].update(seq="4", ref="m@v3")), 2)

    def test_lost_registry_mutations_fail(self):
        for change in (lambda s: s["aliases"][0].update(seq="2"), lambda s: s["aliases"].clear(),
                       lambda s: s["aliases"][0].update(ref="m@v1"), lambda s: s["versions"].clear(),
                       lambda s: s["versions"][0].update(manifest_sha256="b")):
            with self.assertRaises(common.Violation):
                self.kept(change)


class DeviceReturnTests(unittest.TestCase):
    def judge(self, returned):
        weights = {"east": 70, "west": 30}
        document = lambda east: {"epoch": "1", "aliases": {"chat": {
            "east": {"serving": east, "weight": 70}, "west": {"serving": True, "weight": 30}}}}
        docs = [(20 * NS, "east", document(True)), (120 * NS, "east", document(False)),
                *((at * NS, "east", document(east)) for at, east in returned)]
        events = {"device-fault-start": [{"region": "east", "at_ns": 100 * NS}],
                  "device-fault-end": [{"region": "east", "at_ns": 150 * NS}]}
        requests = [{"kind": "route", "scheduled_ns": 10 * NS, "body": {"model": "chat"}, "region": region}
                    for region in ["east"] * 280 + ["west"] * 120]
        case = {"traffic": [{"set_http_id": "w", "phase_start_ns": 0, "phase_end_ns": 50 * NS, "alias": "chat",
                             "weights": weights}], "requests": requests}
        evidence = SimpleNamespace(http=lambda c, i: {"end_ns": 0}, ok=lambda record: True,
                                   events=lambda c, kind: events[kind], header=lambda record, name: record["region"])
        with patch.object(serving, "route_docs", return_value=docs), \
                patch.object(serving, "final_record", side_effect=lambda e, c, request: request):
            return serving.route_documents(evidence, case)

    def test_the_region_must_serve_again(self):
        self.assertEqual(self.judge([(160, False), (230, True)])["shares"], {"east": 280, "west": 120})
        with self.assertRaises(common.Violation):
            self.judge([(160, True), (230, False)])
        with self.assertRaises(common.Incomplete):
            self.judge([(160, True)])


class FailbackPolicyTests(unittest.TestCase):
    def test_no_divergence_needs_no_conflict_list(self):
        with patch.object(failback_policy, "expected_conflicts", return_value=("east", set())):
            self.assertEqual(failback_policy.failback_obligations(None, {"writes": []}), ({"writes": []}, []))

    def test_the_verdicts_of_other_checks_are_not_consulted(self):
        self.assertFalse(hasattr(failback_policy, "conflict_report") or hasattr(failback_policy, "conflict_resolution"))


class SourceLinkTests(unittest.TestCase):
    def test_links_inside_the_tree_are_hashed_and_others_are_refused(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "tree"
            root.mkdir()
            (root / "a").write_text("a")
            plain = common.source_digest(root)
            (root / "b").symlink_to("a")
            self.assertNotEqual(common.source_digest(root), plain)
            for target in ("../outside", "missing"):
                (Path(temp) / "outside").write_text("x")
                (root / "c").unlink(missing_ok=True)
                (root / "c").symlink_to(target)
                with self.assertRaises(common.InvalidSubmission):
                    common.source_digest(root)


if __name__ == "__main__":
    unittest.main()
