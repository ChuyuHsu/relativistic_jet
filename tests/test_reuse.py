"""照 tree 沿用已全綠結果：五個樣本＋部分沿用＋開關關閉＋記錄來源。

樣本（規格驗收 a）：1 同 tree 整批沿用 0 派工；2 只差文件（管制清單外）沿用；
3 差分進管制路徑不沿用；4 同 tree 同項目曾紅過該項目不沿用；5 合入後背景整輪
tree 相同不重跑已綠項。管制清單在模擬器用設定給的 ["src/"]，機制與生產設定相同。
每樣本印一行 REUSE_TEST …，launched＝實際派工數、reused＝整批沿用（1/0）。
"""
import json
import os
import unittest

from jet import reuse, store
from tests.fakes import FakeExecutor
from tests.test_scheduler import Base

TREE_OLD = "123456789abcdef0"
TREE_NEW = "987654321abcdef0"
ITEMS = ["i1", "i2", "i3"]
GATE_ITEMS = ["i1", "i2", "i3", "i4"]


class ReportExecutor(FakeExecutor):
    """會寫報告檔的假執行器：讓排程器的沿用記錄讀得到項目清單（真執行器跑完也會寫 report.json）。"""

    def poll(self, h):
        res = super().poll(h)
        if res is not None and getattr(h.job, "report_path", None):
            universe = GATE_ITEMS if h.job.layer == "gate" else ITEMS
            failed = set(res.failed_items or [])
            if res.status == "timeout":
                items = [{"id": i, "status": "timeout"} for i in universe]
            else:
                items = [{"id": i, "status": "fail" if i in failed else "pass"} for i in universe]
            os.makedirs(os.path.dirname(h.job.report_path), exist_ok=True)
            with open(h.job.report_path, "w", encoding="utf-8") as f:
                json.dump({"items": items}, f)
        return res


class ReuseBase(Base):
    def mk_reuse(self, enabled=True, deny=("src/",), loop=False):
        self.mk(workflow={"mode": "direct_merge", "loop": {"enabled": loop}},
                reuse={"enabled": enabled, "deny_prefixes": list(deny)})
        self.ex = ReportExecutor(self.repo, 0)
        self.s.executor = self.ex
        self.tver = reuse.tool_version(self.cfg)
        self.rs = reuse.DbReuseStore(self.con)

    def seed_set(self, layer, tree, items, commit="oldstack", diff=("src/a.py",), run_id=7, bad=(), skip=()):
        for i in items:
            if i in bad:
                self.rs.record_bad(tree, i, self.tver, run_id=run_id, source=f"run {run_id}", commit_sha=commit)
            elif i not in skip:
                self.rs.record_pass(tree, i, self.tver, run_id=run_id, source=f"run {run_id}", commit_sha=commit)
        self.rs.record_item_set(layer, tree, commit, "m0", self.tver, list(items), list(diff),
                                "pass", run_id=run_id, source=f"run {run_id}")

    def launch_self(self):
        return [j for j in self.ex.started if j.layer == "selftest"]

    def reuse_events(self, branch=None):
        q = "SELECT detail FROM events WHERE kind='reuse'"
        rows = self.con.execute(q + (" AND branch=?" if branch else ""), (branch,) if branch else ()).fetchall()
        return [r["detail"] for r in rows]

    def setup_branch(self, tree):
        self.repo.add("a", files=["src/a.py"])
        self.repo.trees[f"{self.repo.main}>a"] = tree
        self.s.tick()
        self.approve_all("a")


class Samples(ReuseBase):
    def test_sample1_exact_tree_reuse_zero_launch(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        ev = self.reuse_events("a")
        ok_line = any("沿用 run 7＠tree " + TREE_OLD[:9] in e for e in ev)
        print(f"REUSE_TEST sample1_exact launched={launched} reused={int(launched == 0)} items={len(ITEMS)} "
              f"沿用 run 7＠tree {TREE_OLD[:9]}")
        self.assertEqual(launched, 0)
        self.assertTrue(ok_line, ev)

    def test_sample2_docs_only_equivalent(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.between[("oldstack", "m0>a")] = ["README.md"]
        self.setup_branch(TREE_NEW)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST sample2_docs launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 0)

    def test_sample3_denied_path_not_reused(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.between[("oldstack", "m0>a")] = ["src/b.py"]
        self.setup_branch(TREE_NEW)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST sample3_block launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 1)
        self.assertEqual(self.reuse_events("a"), [])

    def test_sample4_poisoned_item_reruns(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS, bad=("i2",))
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        jobs = self.launch_self()
        only = jobs[0].only if jobs else None
        print(f"REUSE_TEST sample4_poison launched={len(jobs)} reused=0 poison_reused=0 only_items={only}")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(only, "i2")

    def test_partial_only_remaining(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS, skip=("i3",))
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        jobs = self.launch_self()
        only = jobs[0].only if jobs else None
        print(f"REUSE_TEST partial launched={len(jobs)} only_items={only} reused_items=2")
        self.assertEqual(only, "i3")

    def test_switch_off_always_runs(self):
        self.mk_reuse(enabled=False)
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST switch_off launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 1)

    def test_record_from_real_run(self):
        """實跑一輪（會寫報告）之後，該 tree 的項目應進沿用庫、項目集合被記下來。"""
        self.mk_reuse()
        self.repo.add("a", files=["src/a.py"])
        self.s.tick()
        self.approve_all("a")
        self.go(until=lambda: self.state("a") == "merged")
        tree = self.repo.tree_hash_of("m0>a")
        self.assertTrue(self.rs.lookup(tree, "i1", self.tver))
        sets = self.rs.item_sets("selftest", self.tver)
        self.assertTrue(sets and sets[0]["items"] == ITEMS, sets)
        print(f"REUSE_TEST record_ok tree_items={len(sets[0]['items'])}")

    def test_sample5_loop_reuse_no_launch(self):
        self.mk_reuse(loop=True)
        self.repo.main = "mX"
        self.repo.trees["mX"] = TREE_OLD
        for i in GATE_ITEMS:
            self.rs.record_pass(TREE_OLD, i, self.tver, run_id=9, source="run 9", commit_sha="oldmain")
        self.rs.record_item_set("gate", TREE_OLD, "oldmain", "oldmain", self.tver, GATE_ITEMS, [],
                                "pass", run_id=9, source="run 9")
        for _ in range(6):
            self.s.tick()
        launched = len([j for j in self.ex.started if j.layer == "gate"])
        rows = self.con.execute("SELECT detail FROM events WHERE kind='loop_green'").fetchall()
        detail = rows[-1]["detail"] if rows else ""
        ok_meta = store.get_meta(self.con, "loop_green") == "mX"
        print(f"REUSE_TEST sample5_loop launched={launched} reused_items={len(GATE_ITEMS) if launched == 0 else 0} "
              f"tree={TREE_OLD[:9]}")
        self.assertEqual(launched, 0)
        self.assertTrue(ok_meta)
        self.assertIn(TREE_OLD[:9], detail)
        self.assertIn("沿用 run 9＠tree " + TREE_OLD[:9], detail)


class StoreRules(unittest.TestCase):
    def test_bad_never_overwritten_by_pass(self):
        import tempfile
        from jet import db
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        con = db.connect(os.path.join(t.name, "a.sqlite"))
        self.addCleanup(con.close)
        rs = reuse.DbReuseStore(con)
        self.assertTrue(rs.record_pass(TREE_OLD, "i1", "v1"))
        self.assertTrue(rs.record_bad(TREE_OLD, "i1", "v1"))
        self.assertFalse(rs.record_pass(TREE_OLD, "i1", "v1"))     # 曾紅過：綠不蓋壞
        self.assertIsNone(rs.lookup(TREE_OLD, "i1", "v1"))
        self.assertTrue(rs.has_bad(TREE_OLD, "i1", "v1"))
        # 不同工具版本是不同鑰匙
        self.assertTrue(rs.record_pass(TREE_OLD, "i1", "v2"))
        print("REUSE_TEST store_poison ok=1")


if __name__ == "__main__":
    unittest.main()
