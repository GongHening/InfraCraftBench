# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The linearizability search on histories with calls that were never answered."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent/"evaluator"))
from history import Unknown, check_history  # noqa: E402

KEY = "kv/6b"
SUCCESS = dict(status="ok", code=None, definite=True)


def refused(code):
    return dict(status="error", code=code, definite=True)


UNANSWERED = dict(status="info", code="TIMEOUT", definite=False)
INDEFINITE = dict(status="error", code="UNAVAILABLE", definite=False)


def put(name, expected, answer, version=None):
    """A conditional write. The name stands for the session, the arguments and the value."""
    return dict(op="put", key=KEY, session=name, sequence="1", args_hash=name, write_hash=name,
                expected_version=str(expected), version=version, **answer)


def read(name=None, version=None):
    answer = refused("NOT_FOUND") if name is None else dict(SUCCESS, version=version, value_hash=name)
    return dict(dict(op="get", key=KEY, args_hash="get", version=None), **answer)


def legal(*calls, crashes=()):
    """Judge calls that follow each other without overlap."""
    history = [dict(call, id=index, invoke=2*index, **{"return":2*index+1}) for index, call in enumerate(calls)]
    return check_history(history, {KEY:{}}, crashes=crashes)[0]


class HistoryTests(unittest.TestCase):
    def test_a_power_loss_ends_in_flight_work(self):
        for prefix in ([], [put("old", 0, SUCCESS, "1")]):
            previous = read("old", "1") if prefix else read()
            lost = put("x", len(prefix), UNANSWERED)
            version = str(len(prefix)+1)
            current = read("x", version)
            cut = (2*(len(prefix)+1),)
            self.assertTrue(legal(*prefix, lost, previous, current))
            self.assertTrue(legal(*prefix, lost, previous, previous, crashes=cut))
            self.assertTrue(legal(*prefix, lost, current, current, crashes=cut))
            self.assertFalse(legal(*prefix, lost, previous, current, crashes=cut))
            self.assertTrue(legal(*prefix, lost, previous, put("x", len(prefix), SUCCESS, version), current,
                                  crashes=cut))

    def test_pre_admission_refusal_during_replay(self):
        success = put("x", 0, SUCCESS, "1")
        for code in ("NOT_LEADER", "UNAVAILABLE"):
            refused_once = put("x", 0, dict(refused(code), retryable=True))
            self.assertTrue(legal(refused_once, success, read("x", "1")))
            self.assertTrue(legal(success, refused_once, success, read("x", "1")))
            self.assertFalse(legal(success, refused_once, dict(success, version="2")))
            self.assertFalse(legal(success, refused_once, read()))

    def test_an_unanswered_write_takes_effect_later_or_never(self):
        for lost in (put("x", 0, UNANSWERED), put("x", 0, INDEFINITE)):
            self.assertTrue(legal(lost, read()))
            self.assertTrue(legal(lost, read(), read("x", "1")))
            self.assertTrue(legal(lost, read(), put("x", 0, SUCCESS, "1"), read("x", "1")))
            self.assertFalse(legal(lost, read("x", "1"), read()))

    def test_one_of_two_rivals_owns_a_version(self):
        lost, rival = put("x", 0, UNANSWERED), put("y", 0, SUCCESS, "1")
        self.assertTrue(legal(lost, rival, put("x", 0, refused("CONFLICT")), read("y", "1")))
        self.assertTrue(legal(lost, put("x", 0, SUCCESS, "1"), put("y", 0, refused("CONFLICT")), read("x", "1")))
        for calls in ((rival, put("x", 0, SUCCESS, "1")),
                      (put("x", 0, SUCCESS, "1"), rival),
                      (rival, read("x", "1")),
                      (rival, put("z", 1, SUCCESS, "2"), put("x", 0, SUCCESS, "1")),
                      (rival, put("x", 0, SUCCESS, "2"))):
            with self.subTest(calls=[(call["op"], call["args_hash"], call["version"]) for call in calls]):
                self.assertFalse(legal(lost, *calls))

    def test_an_answer_binds(self):
        done = put("x", 0, SUCCESS, "1")
        self.assertTrue(legal(done, done, read("x", "1")))
        self.assertFalse(legal(done, read()))
        self.assertFalse(legal(done, put("x", 0, refused("CONFLICT"))))
        changed = dict(put("x", 0, refused("SESSION_CONFLICT")), args_hash="other")
        self.assertTrue(legal(done, changed))
        self.assertFalse(legal(changed, done))
        # A definite error means that this call had no effect. The same request may succeed later.
        failed = put("x", 0, refused("UNAVAILABLE"))
        self.assertTrue(legal(failed, read(), done))
        self.assertFalse(legal(failed, read("x", "1")))

    def test_unanswered_reads_say_nothing_and_malformed_versions_are_no_success(self):
        self.assertTrue(legal(put("x", 0, SUCCESS, "1"), dict(read(), **UNANSWERED), read("x", "1")))
        for version in (1, "01", None):
            with self.subTest(version=version), self.assertRaises(Unknown):
                legal(put("x", 0, SUCCESS, version))


if __name__ == "__main__":
    unittest.main()
