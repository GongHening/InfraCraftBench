# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process ownership cannot cross PID namespaces, nodes or an exec boundary."""
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    from trace import Trace
finally:
    sys.path.pop(0)


APP = '9.000001 execve("/opt/app/build/bin/wren-coord", ["serve"], 0x7ffc) = 0'
CLONE = "10.000001 clone(child_stack=NULL, flags=CLONE_THREAD) = 307 /* 4173881 in strace's PID NS */"
WRITE = ('10.000002 openat(AT_FDCWD</>, "/proc/self/oom_score_adj", O_WRONLY|O_CREAT|O_TRUNC, 0666)'
         ' = 9</proc/42/oom_score_adj>')
SSHD = '10.000003 execve("/usr/sbin/sshd", ["sshd", "-R"], 0x6325) = 0'


class ProcessOwnershipTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.writes = []
        obs = SimpleNamespace(root=Path(root.name), rows={"exec": []},
                              add=lambda stream, **row: self.writes.append((stream, row["node"], row["pid"], row["path"])))
        self.trace = Trace(None, obs)

    def put(self, name, *rows):
        (self.trace.root / name).write_text("".join(row + "\n" for row in rows))

    def test_namespace_collision_does_not_transfer_ownership(self):
        self.put("data-0.4193700", APP, CLONE)
        self.put("coord.307", WRITE, SSHD)
        self.put("data-0.307", WRITE, SSHD)
        self.put("coord.4173881", WRITE, SSHD)
        self.put("data-0.4173881", WRITE)
        self.trace.close()
        self.assertEqual(self.writes, [("writes", "data-0", 4173881, "/proc/self/oom_score_adj")])

    def test_fork_and_vfork_inherit_transitively(self):
        self.put("coord.321", APP, "10.000001 vfork() = 3 /* 322 in strace's PID NS */")
        self.put("coord.322", "10.000002 fork() = 4 /* 323 in strace's PID NS */")
        self.put("coord.323", WRITE.replace("10.000002", "10.000003"))
        self.trace.close()
        self.assertEqual(self.writes, [("writes", "coord", 323, "/proc/self/oom_score_adj")])

    def test_later_exec_does_not_claim_earlier_child(self):
        self.put("coord.321", CLONE, APP.replace("9.000001", "11.000001"))
        self.put("coord.4173881", WRITE)
        self.trace.close()
        self.assertEqual(self.writes, [])

    def test_missing_mapping_is_observer_failure(self):
        self.trace.roots["coord"] = 321
        self.put("coord.321", APP, CLONE.split(" /*")[0])
        self.put("coord.307", WRITE)
        with self.assertRaisesRegex(RuntimeError, "nonempty syscall trace"):
            self.trace.close()

    def test_short_lived_threads_without_calls_do_not_need_assignment(self):
        self.trace.roots["coord"] = 321
        clone = CLONE.split(" /*")[0]
        self.put("coord.321", APP, clone, clone.replace("307", "308"), CLONE)
        self.put("coord.343")
        self.put("coord.344", "10.000003 --- SIGURG {si_signo=SIGURG} ---")
        self.put("coord.4173881", WRITE)
        self.trace.close()
        self.assertEqual(self.writes, [("writes", "coord", 4173881, "/proc/self/oom_score_adj")])

    def test_unmatched_files_must_reconcile_on_the_same_node(self):
        self.trace.roots["coord"] = 321
        self.put("coord.321", APP, CLONE.split(" /*")[0])
        self.put("data-0.307")
        with self.assertRaisesRegex(RuntimeError, "inconsistent child inventory"):
            self.trace.close()

    def test_clone3_uses_the_return_annotation_only(self):
        self.put("coord.321", APP,
                 "10.000001 clone3({flags=CLONE_THREAD} => {parent_tid=[7 /* 325 in strace's PID NS */]}, 88)"
                 " = 7 /* 325 in strace's PID NS */")
        self.put("coord.325", WRITE)
        self.trace.close()
        self.assertEqual(self.writes, [("writes", "coord", 325, "/proc/self/oom_score_adj")])


if __name__ == "__main__":
    unittest.main()
