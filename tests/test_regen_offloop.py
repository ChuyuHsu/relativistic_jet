"""TOOL-JET-REGEN-OFFLOOP：疊單（含重產）在背景算，主迴圈不等；只改文件的卡不跑重產。"""
import os
import sys
import time

from jet import config, db, store
from jet.gitops import GitRepo, RegenCfg
from jet.scheduler import Scheduler
from tests.fakes import FakeExecutor, FakeRepo
from tests.test_gitops import sh
from tests.test_regen import RegenBase, gen, src

SLOW_S = 5


class NullExecutor(FakeExecutor):
    """真 git 的提交碼 FakeRepo 不認得：一律當全綠。"""

    def __init__(self):
        super().__init__(FakeRepo())
        self.repo.reds_of = lambda sha, layer="gate": set()


class RegenOffloopTest(RegenBase):
    def _report(self, case, fn):
        ok = 0
        try:
            fn()
            ok = 1
        finally:
            print(f"\nRGO_TEST case={case} ok={ok}", flush=True)

    def _sched(self, cmd, **over):
        d = {"git": {"remote": self.remote}, "paths": {"state_dir": os.path.join(self.tmp, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "policy": {"require_approval": False}, "workflow": {"mode": "direct_merge"},
             "compose": {"regen": {"cmd": cmd, "paths": self.cfg.paths, "timeout_s": 60}}}
        for k, v in over.items():
            d.setdefault(k, {}).update(v)
        self.con = db.connect(os.path.join(self.tmp, "a.sqlite"))
        self.addCleanup(self.con.close)
        self.ex = NullExecutor()
        s = Scheduler(config.parse(d), self.con, self.repo, self.ex, foreign_busy=lambda cores, pgids: set(),
                      resources_ok=lambda: True)
        self.addCleanup(s._stacker.finish_current)
        return s

    def _wait(self, s, step):
        end = time.time() + 60
        while s._stacker.pending(step):
            self.assertLess(time.time(), end, "背景疊單一直沒算完")
            time.sleep(0.02)

    def test_loop_not_blocked(self):
        def run():
            self.card("ca", src("^x"), gen())
            slow = [sys.executable, "-c", f"import time, runpy; time.sleep({SLOW_S}); runpy.run_path('gen.py')"]
            s = self._sched(slow)
            t0 = time.monotonic()
            s.tick()
            took = time.monotonic() - t0
            self.assertTrue(s._stacker.pending("selftest"), "重產應該正在背景跑")
            self.assertLess(took, 1.0)
            self.assertIn("baseline", {j.kind for j in s.jobs.values()}, "同一輪整輪要照常派出")
            self.assertEqual(store.get_branch(self.con, "ca")["state"], "pending")
            with self.assertLogs("jet", "INFO") as cm:
                self._wait(s, "selftest")
            self.assertRegex("\n".join(cm.output), r"JET_STACK_DONE n=1 s=\d+\.\d regen=1 skip=0")
            for _ in range(200):                             # 結果好了：照原流程自測、合進 main
                s.tick()
                if store.get_branch(self.con, "ca")["state"] == "merged":
                    break
                time.sleep(0.1)
            self.repo.fetch()
            self.assertNotEqual(self.repo.main_sha(), self.main)
            self.assertEqual(self.show(self.repo.main_sha(), "gen.txt"), gen("x"))
            self.assertTrue(self.repo.is_ancestor(self.main, self.repo.main_sha()))
        self._report("loop_not_blocked", run)

    def test_same_result(self):
        def run():
            a = self.card("ca", src("^x"), gen())            # 沒帶重產結果：重產會改到清單內的檔
            b = self.make("cb", {"other2.txt": "b\n"})
            c = self.make("cc", {"other3.txt": "c\n"}, start="cb")          # 疊在 cb 上
            items = [("ca", a), ("cb", b), ("cc", c)]
            ref = GitRepo(self.remote, os.path.join(self.tmp, "work_ref"))  # 另一份鏡像：重產快取不共用
            ref.fetch()
            ref.regen = RegenCfg([sys.executable, "gen.py"], self.cfg.paths, 60)
            want = ref.stack(self.main, items)
            s = self._sched([sys.executable, "gen.py"])
            self.repo.regen.message = ref.regen.message
            self.assertIsNone(s._stack("selftest", self.main, items))
            self._wait(s, "selftest")
            got = s._stack("selftest", self.main, items)
            self.assertEqual(got, want)                      # kept、prefixes、empty、failed、regen 逐欄
            self.assertEqual((got.kept, sorted(got.regen)), ([0, 1, 2], [0]))
            self.assertEqual([self.repo._out("rev-parse", p + "^{tree}") for p in got.prefixes],
                             [ref._out("rev-parse", p + "^{tree}") for p in want.prefixes])
        self._report("same_result", run)

    def test_docs_skip(self):
        def run():
            d = self.make("cd", {"docs/a.txt": "x\n", "note.md": "y\n"})
            m = self.make("cm", {"docs/b.txt": "x\n", "c.txt": "改程式\n"})
            self.repo.regen = RegenCfg([sys.executable, "-c", "raise SystemExit(1)"], self.cfg.paths, 60)
            with self.assertLogs("jet", "INFO") as cm:
                r = self.repo.stack(self.main, [("cd", d)])
            self.assertEqual((r.kept, r.failed, r.regen), ([0], {}, {}))    # 指令一跑就會失敗：沒失敗＝沒跑
            self.assertIn(f"JET_REGEN_SKIP sha={r.prefixes[0][:9]} why=docs_only", "\n".join(cm.output))
            self.assertIn(0, self.repo.stack(self.main, [("cm", m)]).failed)  # 混了別的檔就照跑
        self._report("docs_skip", run)

    def test_docs_in_regen_paths_runs(self):
        def run():
            d = self.make("cd", {"docs/table.md": "手改\n"})
            self.repo.regen = RegenCfg([sys.executable, "-c", "open('docs/table.md','w').write('重產\\n')"],
                                       ["docs/table.md"], 60)
            r = self.repo.stack(self.main, [("cd", d)])
            self.assertEqual((r.kept, list(r.regen)), ([0], [0]))
            self.assertEqual(self.show(r.prefixes[0], "docs/table.md"), "重產\n")
        self._report("docs_in_regen_paths_runs", run)

    def test_stale_discarded(self):
        def run():
            a1 = self.card("ca", src("^x"), gen())
            s = self._sched([sys.executable, "-c", "import time, runpy; time.sleep(1); runpy.run_path('gen.py')"])
            self.assertIsNone(s._stack("direct", self.main, [("ca", a1)]))
            a2 = self.card("ca", src("^x", "$y"), gen())     # 算到一半卡換頭
            self.assertIsNone(s._stack("direct", self.main, [("ca", a2)]))
            self._wait(s, "direct")                          # 舊的那份算完
            with self.assertLogs("jet", "INFO") as cm:
                self.assertIsNone(s._stack("direct", self.main, [("ca", a2)]))    # 舊結果不用，交新的
            self.assertIn("JET_STACK_STALE step=direct", "\n".join(cm.output))
            self._wait(s, "direct")
            res = s._stack("direct", self.main, [("ca", a2)])
            self.assertEqual(self.show(res.prefixes[0], "gen.txt"), gen("x", "y"))
            sh(self.dev, "checkout", "-q", "main")           # main 往前：底不同也要重算
            self.write("z.txt", "z\n")
            m2 = self.commit("main 往前")
            sh(self.dev, "push", "-q", "origin", "main")
            self.repo.fetch()
            self.assertIsNone(s._stack("direct", m2, [("ca", a2)]))
        self._report("stale_discarded", run)

    def test_background_error_raised_in_loop(self):
        s = self._sched([sys.executable, "gen.py"])
        bad = "0" * 40
        self.assertIsNone(s._stack("direct", bad, [("ca", bad)]))
        self._wait(s, "direct")
        with self.assertRaises(Exception):
            s._stack("direct", bad, [("ca", bad)])
        self.assertIsNone(s._stack("direct", bad, [("ca", bad)]))      # 不留壞結果：下一次重算
