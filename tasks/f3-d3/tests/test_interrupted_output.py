"""Cross-check a SIGKILL-interrupted strace record with native syscall returns."""
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_output import read_writes
    from multinode.multinode_trace import TRACE_ROW
finally:
    sys.path.pop(0)


class InterruptedOutputTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.trace = Path(work.name) / "pid-21-99.21"
        self.trace.write_text(
            '1.000001 write(1, "\\x61", 1) = 1\n'
            ' | 00000  ' + '61'.ljust(48) + ' a |\n'
            '1.000002 write(1, "\\x62\\x63", 2) = ?\n'
            '1.000003 +++ killed by SIGKILL +++\n')
        self.events = [(12, "output_write", 1, "fd=1 count=1"),
                       (13, "output_return", 2, "accepted=1"),
                       (15, "output_write", 3, "fd=1 count=2"),
                       (16, "output_return", 4, "accepted=2")]
        self.refs = {}

    def read(self):
        rows = read_writes([self.trace], native=(self.trace.name, self.events, "audit-send.trace"), refs=self.refs)
        return b"".join(row[2] for row in rows)

    def test_return_count_and_trace_provenance(self):
        self.assertEqual(self.read(), b"abc")
        self.assertEqual(self.refs[self.trace.name, 3],
                         {"file": "audit-send.trace", "enter_line": 15, "return_line": 16})
        self.events[-1] = (16, "output_return", 4, "accepted=1")
        self.assertEqual(self.read(), b"ab")

    def test_peer_traceback_interrupted_in_a_rank_kill(self):
        text = self.trace.read_text().replace(r'write(1, "\x62\x63", 2)', 'write(2, "' + r'\x62' * 1684 + '", 1684)')
        self.trace.write_text(text)
        self.events[-2:] = [(15, "output_write", 3, "fd=2 count=1684"),
                            (16, "output_return", 4, "accepted=1684")]
        self.assertEqual(self.read(), b"a" + b"b" * 1684)
        self.events.pop()
        with self.assertRaises(RuntimeError):
            self.read()

    def test_sigkill_at_ptrace_stop_before_syscall_dispatch(self):
        row = TRACE_ROW.search("python-21 [002] ..... 123.000000: sys_write(fd: 1, buf: 7f00, count: 1)")
        entry = (11, row["event"], 1, row["fields"])
        exit_record = (19, "sched_process_exit", 9, "comm=python pid=21 prio=120")
        complete = [entry, *self.events[:2], exit_record]
        self.events = complete
        self.assertEqual(self.read(), b"a")
        proof = self.refs[self.trace.name, 3]
        self.assertEqual(proof["classification"], "killed_before_dispatch")
        self.assertEqual(proof["exit_line"], 19)
        for self.events in (complete[:-1], complete[1:], [entry, *complete],
                            [*complete[:-1], (18, "sys_write", 8, "fd: 1, buf: 7f00, count: 2)"), exit_record],
                            [*complete[:-1], (*exit_record[:3], "comm=python pid=22 prio=120")],
                            [(14, *entry[1:]), *complete[1:]]):
            with self.subTest(events=self.events), self.assertRaises(RuntimeError):
                self.read()

    def test_raw_writev_still_uses_the_fd_dumps_and_returned_count(self):
        self.trace.write_text(
            '1.000001 writev(0x1, 0x7ffc0000, 0x2) = 0xc\n'
            ' * 5 bytes in buffer 0\n'
            ' | 00000  ' + '68 65 6c 6c 6f'.ljust(48) + ' hello |\n'
            ' * 7 bytes in buffer 1\n'
            ' | 00000  ' + '20 77 6f 72 6c 64 21'.ljust(48) + '  world! |\n')
        self.assertEqual(self.read(), b"hello world!")
        self.trace.write_text('1.000001 writev(0x2, 0x7ffc0000, 0x2) = ?\n1.000002 +++ killed by SIGKILL +++\n')
        with self.assertRaises(RuntimeError):
            self.read()

    def test_missing_or_unbound_trace(self):
        with self.assertRaises(RuntimeError):
            read_writes([self.trace])
        with self.assertRaises(RuntimeError):
            read_writes([self.trace], native=("other", self.events, "audit-send.trace"), refs={})
        original = self.events
        for self.events in (original[:-1], original[2:], original + original,
                            original[:-1] + [(16, "output_return", 4, "accepted=3")],
                            [(12, "output_write", 1, "fd=2 count=1")] + original[1:]):
            with self.assertRaises(RuntimeError):
                self.read()

    def test_unknown_payload_or_nonfatal_exit_is_not_a_proof(self):
        original = self.trace.read_text()
        for before, after in (('"\\x62\\x63"', '""...'), ("SIGKILL", "SIGTERM"), ("write(", "writev(")):
            self.trace.write_text(original.replace(before, after))
            with self.assertRaises(RuntimeError):
                self.read()


if __name__ == "__main__":
    unittest.main()
