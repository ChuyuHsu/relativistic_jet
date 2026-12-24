"""FIX-JET-CHILD-BASE：子卡自測的底是合入目標的頭，不是父卡的頭；main 一直換頭時算好的疊單照用；staging 卡先派。

全部用臨時 git repo、真 stack()（含背景重產）、真 Scheduler 的派工函式；只有測試工作本身是假執行器。
每個案例印一行 CB_CASE。
"""
import os
import sys
import time

from jet import config, db, store
from jet.scheduler import Scheduler
from tests.test_gitops import sh
from tests.test_regen import RegenBase
from tests.test_regen_offloop import NullExecutor


class ChildBaseTest(RegenBase):
    def setUp(self):
        super().setUp()
        self.n_main = 0

    def sched(self, regen=False):
        d = {"git": {"remote": self.remote, "staging": "staging", "staging_patterns": ["dev/stg/*", "dev/stg-*"]},
             "paths": {"state_dir": os.path.join(self.tmp, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "policy": {"require_approval": False}, "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}}   # 背景整輪會先占核，這裡不測它
        if regen:
            d["compose"] = {"regen": {"cmd": [sys.executable, "gen.py"], "paths": self.cfg.paths, "timeout_s": 60}}
        self.con = db.connect(os.path.join(self.tmp, "a.sqlite"))
        self.addCleanup(self.con.close)
        s = Scheduler(config.parse(d), self.con, self.repo, NullExecutor(), foreign_busy=lambda cores, pgids: set(),
                      resources_ok=lambda: True)
        self.addCleanup(s._stacker.finish_current)
        s.main = self.repo.main_sha()
        return s

    def row(self, name, sha, parent=None, state="pending", seen=1000.0):
        self.con.execute("INSERT INTO branches(name,head_sha,content_id,parent,state,seen_at,updated_at) "
                         "VALUES(?,?,?,?,?,?,?)", (name, sha, "c-" + name, parent, state, seen, seen))

    def advance(self, s=None):
        """main 往前一筆（改不相干的檔），排隊器也看到新頭。"""
        self.n_main += 1
        sh(self.dev, "fetch", "-q", "origin")
        sh(self.dev, "checkout", "-q", "-B", "main", "origin/main")
        self.write(f"z{self.n_main}.txt", "z\n")
        self.commit(f"main 往前 {self.n_main}")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        if s is not None:
            s.main = self.repo.main_sha()
        return self.repo.main_sha()

    def wait(self, s, step="selftest"):
        end = time.time() + 60
        while s._stacker.pending(step):
            self.assertLess(time.time(), end, "背景疊單一直沒算完")
            time.sleep(0.02)

    def runs(self, name, kind="selftest"):
        return self.con.execute("SELECT * FROM runs WHERE branch=? AND kind=? ORDER BY id", (name, kind)).fetchall()

    def state(self, name):
        return store.get_branch(self.con, name)["state"]

    def pair(self):
        p = self.make("dev/pa", {"b.txt": "父卡\n"})
        return p, self.make("dev/ch", {"c.txt": "子卡\n"}, start="dev/pa")

    def test_child_unmerged(self):
        p, c = self.pair()
        main = self.advance()
        s = self.sched()
        self.row("dev/pa", p, state="queued")
        self.row("dev/ch", c, parent="dev/pa")
        self.assertEqual(s._merge_base_sha("dev/ch"), p, "這個函式照舊回父卡頭（內容指紋在用）")
        s._dispatch_selftests()
        rs = self.runs("dev/ch")
        print(f"\nCB_CASE child_unmerged launched={len(rs)}", flush=True)
        self.assertEqual(len(rs), 1, store.get_branch(self.con, "dev/ch")["reject_reason"])
        base_ok = rs[0]["base_sha"] == main and self.repo.is_ancestor(main, rs[0]["commit_sha"])
        print(f"\nCB_CASE child_unmerged base_is_main={int(base_ok)}", flush=True)
        self.assertTrue(base_ok)
        self.assertEqual(self.show(rs[0]["commit_sha"], "b.txt"), "父卡\n")
        self.assertEqual(self.show(rs[0]["commit_sha"], "c.txt"), "子卡\n")

    def test_child_parent_merged(self):
        p, c = self.pair()
        r = self.repo.stack(self.repo.main_sha(), [("dev/pa", p)])       # 父卡壓成一筆進 main
        self.repo.fast_forward_main(r.prefixes[-1], self.repo.main_sha())
        self.repo.fetch()
        main = self.advance()
        s = self.sched()
        self.row("dev/pa", p, state="merged")
        self.row("dev/ch", c, parent="dev/pa")
        s._sync_squashed_tips()
        s._dispatch_selftests()
        rs = self.runs("dev/ch")
        ok = len(rs) == 1 and rs[0]["base_sha"] == main and self.repo.is_ancestor(main, rs[0]["commit_sha"])
        print(f"\nCB_CASE child_parent_merged base_is_main={int(ok)}", flush=True)
        self.assertTrue(ok, store.get_branch(self.con, "dev/ch")["reject_reason"])
        self.assertEqual(self.show(rs[0]["commit_sha"], "c.txt"), "子卡\n")

    def test_recheck_child(self):
        p, c = self.pair()
        main = self.advance()
        s = self.sched()
        self.row("dev/pa", p, state="queued")
        self.row("dev/ch", c, parent="dev/pa", state="selftesting")
        ok = True
        for mode in ("main", "retry"):                   # 乾淨底上複驗；同一個提交重跑（要重疊）
            s._rc_wait["dev/ch"] = {"new_red": {"x"}, "items": ["x"], "run_id": None, "approved": (None, 0), "mode": mode}
            s._start_rechecks()
            rs = self.runs("dev/ch", "recheck")
            self.assertEqual(self.state("dev/ch"), "selftesting", "疊單被判成疊不上")
            ok = ok and rs and rs[-1]["base_sha"] == main and (
                rs[-1]["commit_sha"] == main if mode == "main" else self.repo.is_ancestor(main, rs[-1]["commit_sha"]))
        ok = ok and len(rs) == 2
        print(f"\nCB_CASE recheck_child base_is_main={int(bool(ok))}", flush=True)
        self.assertTrue(ok)

    def test_stg(self):
        sh(self.dev, "checkout", "-q", "-B", "staging", "origin/main")
        self.write("stg.txt", "只在 staging\n")
        self.commit("staging")
        sh(self.dev, "push", "-q", "origin", "staging")
        h = self.make("dev/stg-fix", {"b.txt": "修\n"}, start="staging")
        n = self.make("dev/normal", {"c.txt": "一般\n"})
        self.advance()
        s = self.sched()
        stg = self.repo.branch_sha("staging")
        self.row("dev/normal", n, seen=10.0)             # 一般卡早到：staging 卡還是先派
        self.row("dev/stg-fix", h, seen=20.0)
        s._dispatch_selftests()
        rs = self.runs("dev/stg-fix")
        ok = len(rs) == 1 and rs[0]["base_sha"] == stg and self.show(rs[0]["commit_sha"], "stg.txt") == "只在 staging\n"
        print(f"\nCB_CASE stg base_is_staging={int(ok)}", flush=True)
        self.assertTrue(ok)

        def order(*names):
            rows = [store.get_branch(self.con, x) for x in names]
            return [r["name"] for r in sorted(rows, key=lambda r: s._selftest_order_key(r, 30.0))]
        self.row("dev/hotfix-x", n, seen=30.0)
        self.row("dev/manual", n, seen=30.0)
        self.con.execute("UPDATE branches SET prio_override=5 WHERE name='dev/manual'")
        got = order("dev/normal", "dev/stg-fix", "dev/hotfix-x", "dev/manual")
        first = self.con.execute("SELECT branch FROM runs WHERE kind='selftest' ORDER BY id").fetchone()["branch"]
        ok = first == "dev/stg-fix" and got == ["dev/manual", "dev/hotfix-x", "dev/stg-fix", "dev/normal"]
        print(f"\nCB_CASE stg_first ok={int(ok)}", flush=True)
        self.assertTrue(ok, (first, got))

    def test_main_moving(self):
        h = self.make("dev/ca", {"other2.txt": "a\n"})
        s = self.sched(regen=True)
        self.row("dev/ca", h)
        base0, calls = s.main, 0
        with self.assertLogs("jet", "INFO") as cm:
            for _ in range(5):                           # 每次疊單算完之前 main 都換頭
                calls += 1
                s._dispatch_selftests()
                if self.runs("dev/ca"):
                    break
                self.advance(s)
                self.wait(s)
        rs = self.runs("dev/ca")
        print(f"\nCB_CASE main_moving launched={len(rs)}", flush=True)
        self.assertEqual((len(rs), calls), (1, 2))
        ok = rs[0]["base_sha"] == base0 != s.main and self.repo.is_ancestor(base0, rs[0]["commit_sha"]) \
            and not self.repo.is_ancestor(s.main, rs[0]["commit_sha"])
        print(f"\nCB_CASE main_moving base_recorded_ok={int(ok)}", flush=True)
        self.assertTrue(ok)
        self.assertIn(f"JET_STACK_REUSE card=dev/ca base={base0[:9]} now={s.main[:9]}", "\n".join(cm.output))
        items = [("dev/ca", h)]                          # 用過一次就不再跨底沿用：退回重測要疊在新的 main 上
        self.advance(s)
        self.assertEqual(s._stack_selftest(s.main, items), (None, s.main))

    def test_old_tips_change_still_reused(self):
        h = self.make("dev/ca", {"other2.txt": "a\n"})
        s = self.sched(regen=True)
        items, base0 = [("dev/ca", h)], s.main
        self.assertIsNone(s._stack_selftest(s.main, items)[0])
        self.wait(s)
        self.repo.squashed_tips = frozenset(["f" * 40])
        res, base = s._stack_selftest(self.advance(s), items)
        self.assertIsNotNone(res)
        self.assertEqual(base, base0)

    def test_head_changed(self):
        h1 = self.make("dev/ca", {"other2.txt": "a\n"})
        s = self.sched(regen=True)
        self.assertIsNone(s._stack_selftest(s.main, [("dev/ca", h1)])[0])
        self.wait(s)
        h2 = self.make("dev/ca", {"other2.txt": "b\n"})
        self.advance(s)
        res, _ = s._stack_selftest(s.main, [("dev/ca", h2)])
        print(f"\nCB_CASE head_changed reused={int(res is not None)}", flush=True)
        self.assertIsNone(res)

    def test_base_not_ancestor(self):
        """目標換過（算的底不在現在的底的歷史裡）：不沿用。"""
        h = self.make("dev/ca", {"other2.txt": "a\n"})
        s = self.sched(regen=True)
        side = self.make("dev/side", {"b.txt": "旁支\n"})
        self.assertIsNone(s._stack_selftest(side, [("dev/ca", h)])[0])
        self.wait(s)
        self.assertIsNone(s._stack_selftest(self.advance(s), [("dev/ca", h)])[0])

    def test_direct_moving(self):
        h = self.make("dev/ca", {"other2.txt": "a\n"})
        s = self.sched(regen=True)
        items, reused = [("dev/ca", h)], 0
        for step in ("direct", "batch", "batch_push", "docs", "recheck"):
            for prep in (step, "selftest"):              # 自己算的舊底、自測算的舊底，都不准拿來合
                self.assertIsNone(s._stack(prep, s.main, items))
                self.wait(s, prep)
                self.advance(s)
                reused += s._stack(step, s.main, items) is not None
                self.wait(s, step)
        print(f"\nCB_CASE direct_moving reused={reused}", flush=True)
        self.assertEqual(reused, 0)
