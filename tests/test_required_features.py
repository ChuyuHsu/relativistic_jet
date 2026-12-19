"""換版防呆改讀必填功能清單（jet/required_features.txt）：三項（QUEUE-GUARD／CARD-ORDER／
GATE-QUEUE）缺任一就拒切；清單缺檔也拒切（fail closed）。"""
import os
import shutil
import tempfile
import types
import unittest

from jet import guard

ALL_LINES = (
    "QUEUE-GUARD _approved_sha_mismatch tests/test_queue_guard.py\n"
    "CARD-ORDER lease_groups tests/test_group_order.py\n"
    "GATE-QUEUE lease_reservation tests/test_gate_queue.py\n"
)


def ok_runner(argv, cwd):
    return types.SimpleNamespace(returncode=0, stdout="3 passed", stderr="")


class RequiredFeaturesTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jet-reqfeat-")
        os.makedirs(os.path.join(self.root, "releases"))

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def release(self, name, lines=ALL_LINES, with_symbols=("guard", "group", "gate"), with_tests=True):
        d = os.path.join(self.root, "releases", name)
        os.makedirs(os.path.join(d, "jet"))
        os.makedirs(os.path.join(d, "tests"))
        body = ""
        if "guard" in with_symbols:
            body += "def _approved_sha_mismatch(self, row):\n    return False\n"
        if "group" in with_symbols:
            body += "# lease_groups 表在 db.py 建（假樹這裡只放字樣代表鍵在）\nLEASE_GROUPS_TABLE = 'lease_groups'\n"
        if "gate" in with_symbols:
            body += "LEASE_RESERVATION_DEFAULT = True  # lease_reservation 設定鍵\n"
        with open(os.path.join(d, "jet", "sched_source.py"), "w", encoding="utf-8") as f:
            f.write(body)
        if lines is not None:
            with open(os.path.join(d, "jet", "required_features.txt"), "w", encoding="utf-8") as f:
                f.write(lines)
        if with_tests:
            for fn in ("test_queue_guard.py", "test_group_order.py", "test_gate_queue.py"):
                with open(os.path.join(d, "tests", fn), "w", encoding="utf-8") as f:
                    f.write("# 迴歸測試（假樹）\n")
        return d

    def test_missing_list_file_refused(self):
        self.release("bad", lines=None)
        with self.assertRaises(guard.GuardError) as cm:
            guard.check_release_guard(self.root, "bad", runner=ok_runner)
        self.assertIn("required_features.txt", str(cm.exception))

    def test_missing_one_symbol_refused(self):
        self.release("bad", with_symbols=("guard", "gate"))   # CARD-ORDER 的 lease_groups 不在
        with self.assertRaises(guard.GuardError) as cm:
            guard.check_release_guard(self.root, "bad", runner=ok_runner)
        self.assertIn("lease_groups", str(cm.exception))
        self.assertIn("CARD-ORDER", str(cm.exception))

    def test_all_three_present_passes_and_runs_all_tests(self):
        self.release("good")
        seen = {}

        def runner(argv, cwd):
            seen["argv"] = argv
            return types.SimpleNamespace(returncode=0, stdout="ok", stderr="")

        self.assertTrue(guard.check_release_guard(self.root, "good", runner=runner))
        for fn in ("tests/test_queue_guard.py", "tests/test_group_order.py", "tests/test_gate_queue.py"):
            self.assertIn(fn, seen["argv"])


if __name__ == "__main__":
    unittest.main()
