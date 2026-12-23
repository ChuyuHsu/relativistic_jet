"""TOOL-JET-STACK-EMPTY-WHO：疊鏈壓出空結果時，認對是哪一張。

全部用臨時 git repo（tests.test_gitops.Base）造真分支、算真 stack()，
再把結果丟進真的 _dispatch_selftests（stub 只代勞核配給與先決條件檢查，
不模擬 stack）。每例印一行 SEW_CASE。
"""
import os
import unittest
from types import SimpleNamespace

from jet import db, store
from jet.sched_selftest import SelftestMixin
from jet.sched_stack import StackMixin, StackWorker
from tests.test_gitops import Base, sh


class _Stub(SelftestMixin, StackMixin):
    """驅動真 _dispatch_selftests 的最小外殼：stack／store／_chain 都走真的，
    _launch 只記錄（不真開工作），其餘先決條件一律放行。"""

    def __init__(self, con, repo):
        self.con = con
        self.repo = repo
        self.cfg = SimpleNamespace(order="direct", max_selftest_slots=0,
                                   max_selftest_slots_with_batch=0, reserve_for_selftest=0,
                                   selftest_cores=1, selftest_timeout_s=60)
        self.jobs = {}
        self.batch = None
        self._blocked = set()
        self._wait_proven = set()
        self._entries = {}
        self._stacker = StackWorker()
        self.launched = []          # [(branch, sha)]

    def clock(self):
        return 1000.0

    def _nightly_starving(self):
        return False

    def _direct_docs(self, r):
        return False

    def _approved(self, r):
        return True

    def _parent_waiting(self, r):
        return False

    def _target_head_sha(self, name):
        return self.repo.main_sha()

    def _is_staging_card(self, name):
        return False

    def _stale_parent(self, r):
        return False

    def _launch(self, *a, **kw):
        self.launched.append((kw.get("branch"), a[2] if len(a) > 2 else None))
        return True


class StackEmptyWhoTest(Base):
    def _first(self, first):
        """a.txt 把第一行換成 first（其餘 2..30 行照 Base 的內容）。"""
        return first + "\n" + "".join(f"line {i}\n" for i in range(2, 31))

    def _pair(self, parent_files, child_files):
        p = self.make("parentcard", parent_files)
        c = self.make("childcard", child_files, start="parentcard")
        return p, c

    def _advance_main(self, files):
        sh(self.dev, "checkout", "-q", "main")
        for k, v in files.items():
            self.write(k, v)
        self.commit("main 前進")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        return self.repo.main_sha()

    def _dispatch_child(self, p_sha, c_sha):
        con = db.connect(os.path.join(self.tmp, "sew.sqlite"))
        self.addCleanup(con.close)
        con.execute("INSERT INTO branches(name,head_sha,content_id,parent,state,seen_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?)",
                    ("parentcard", p_sha, "c-parentcard", None, "selftest_green", 1000.0, 1000.0))
        con.execute("INSERT INTO branches(name,head_sha,content_id,parent,state,seen_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?)",
                    ("childcard", c_sha, "c-childcard", "parentcard", "pending", 1000.0, 1000.0))
        stub = _Stub(con, self.repo)
        with self.assertLogs("jet", level="INFO") as cm:
            stub._dispatch_selftests()
        row = store.get_branch(con, "childcard")
        launched = sum(1 for b, _sha in stub.launched if b == "childcard")
        return row, launched, "\n".join(cm.output), stub

    def _parent_conflict_pair(self):
        p, c = self._pair({"a.txt": self._first("parent-line1")}, {"c.txt": "childc\n"})
        self._advance_main({"a.txt": self._first("main-line1")})
        return p, c

    def test_child_conflict(self):
        """子卡自己撞檔：退回原因不該說成「壓合結果是空的」。"""
        p, c = self._pair({"b.txt": "parent\n"}, {"a.txt": self._first("child-line1")})
        self._advance_main({"a.txt": self._first("main-line1")})
        res = self.repo.stack(self.repo.main_sha(), [("parentcard", p), ("childcard", c)])
        self.assertEqual(res.kept, [0])
        self.assertEqual(res.empty, [])
        row, launched, logs, _stub = self._dispatch_child(p, c)
        reason = row["reject_reason"] or ""
        says_empty = 1 if "壓合結果是空的" in reason else 0
        print(f"SEW_CASE child_conflict says_empty={says_empty}", flush=True)
        self.assertEqual(says_empty, 0, reason)
        self.assertEqual(launched, 0)
        self.assertEqual(row["state"], "rejected")
        self.assertIn("JET_STACK_SKIP card=childcard who=childcard idx=1 why=conflict", logs)

    def test_parent_empty(self):
        """只有父卡是空的（內容已在 main）、子卡疊得上：照疊好的結果測子卡，不退。"""
        p, c = self._pair({"b.txt": "inmain\n"}, {"c.txt": "childc\n"})
        self._advance_main({"b.txt": "inmain\n"})
        res = self.repo.stack(self.repo.main_sha(), [("parentcard", p), ("childcard", c)])
        self.assertEqual(res.kept, [1])
        self.assertEqual(res.empty, [0])
        row, launched, logs, stub = self._dispatch_child(p, c)
        print(f"SEW_CASE parent_empty launched={launched}", flush=True)
        self.assertEqual(launched, 1)
        self.assertEqual(row["state"], "selftesting")
        self.assertIn("JET_STACK_SKIP card=childcard who=parentcard idx=0 why=empty", logs)
        self.assertEqual(stub.launched[0][1], res.prefixes[-1])   # 測的是疊好子卡那個 sha
        self.assertEqual(self.repo.show_file(res.prefixes[-1], "c.txt"), "childc\n")
        self.assertEqual(self.repo.show_file(res.prefixes[-1], "b.txt"), "inmain\n")

    def test_child_empty(self):
        """子卡自己是空的：照舊退回、不測（空的子卡不准測、不准標已合入）。"""
        p, c = self._pair({"b.txt": "parent\n"}, {"c.txt": "same\n"})
        self._advance_main({"c.txt": "same\n"})
        res = self.repo.stack(self.repo.main_sha(), [("parentcard", p), ("childcard", c)])
        self.assertEqual(res.kept, [0])
        self.assertEqual(res.empty, [1])
        row, launched, logs, _stub = self._dispatch_child(p, c)
        print(f"SEW_CASE child_empty launched={launched}", flush=True)
        self.assertEqual(launched, 0)
        self.assertEqual(row["state"], "rejected")
        self.assertIn("壓合結果是空的（內容已在 main？不測也不合）", row["reject_reason"] or "")
        self.assertIn("JET_STACK_SKIP card=childcard who=childcard idx=1 why=empty", logs)

    def test_parent_conflict(self):
        """父卡撞檔：退回原因寫明是哪張父卡撞檔，子卡退回照舊。"""
        p, c = self._parent_conflict_pair()
        res = self.repo.stack(self.repo.main_sha(), [("parentcard", p), ("childcard", c)])
        self.assertEqual(res.kept, [])
        self.assertEqual(res.empty, [])
        row, launched, logs, _stub = self._dispatch_child(p, c)
        reason = row["reject_reason"] or ""
        names_parent = 1 if "parentcard" in reason else 0
        print(f"SEW_CASE parent_conflict names_parent={names_parent}", flush=True)
        self.assertEqual(names_parent, 1, reason)
        self.assertEqual(launched, 0)
        self.assertEqual(row["state"], "rejected")
        self.assertIn("JET_STACK_SKIP card=childcard who=parentcard idx=0 why=conflict", logs)

    def test_skip_log(self):
        """鏈裡沒疊上的每一張都寫一行 JET_STACK_SKIP（父＋子兩張都要有）。"""
        p, c = self._parent_conflict_pair()
        _row, _launched, logs, _stub = self._dispatch_child(p, c)
        want = ["JET_STACK_SKIP card=childcard who=parentcard idx=0 why=conflict",
                "JET_STACK_SKIP card=childcard who=childcard idx=1 why=conflict"]
        ok = 1 if all(w in logs for w in want) and logs.count("JET_STACK_SKIP") == 2 else 0
        print(f"SEW_CASE skip_log ok={ok}", flush=True)
        self.assertEqual(ok, 1, logs)


if __name__ == "__main__":
    unittest.main()
