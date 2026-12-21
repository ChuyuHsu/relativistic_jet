"""TOOL-BG-FULL-NET：背景整輪跑完後對同一個 main 頭排背景加項（workflow.loop.extra）。

假執行器；印 BG_EXTRA_* 四行給看板單驗收用。"""
import json
import unittest

from jet import config, ops, store
from jet.leases import PRIOS
from tests.test_scheduler import Base

ONLY = "x_shop_netpair_rejoin_exp_flow"
EXTRA = [{"kind": "bgnet", "only": [ONLY], "cores": 3, "timeout_s": 900}]


class BgExtraBase(Base):
    def mk2(self, **over):
        loop = {"enabled": True, "extra": EXTRA}
        loop.update(over.pop("loop", {}))
        s = self.mk(workflow={"mode": "direct_merge", "loop": loop},
                    cores={"pool": "0-7", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 1}, **over)
        self.now = [1000.0]
        s.clock = lambda: self.now[0]
        return s

    def extra_jobs(self):
        return [j for j in self.ex.started if j.only == ONLY]

    def extra_runs(self):
        return list(self.con.execute("SELECT id, commit_sha, status FROM runs WHERE kind='bgextra' ORDER BY id"))


class BgExtraTest(BgExtraBase):
    def test_launch_after_baseline(self):
        s = self.mk2()
        main = self.repo.main
        self.assertEqual(self.extra_jobs(), [])
        for _ in range(4):
            s.tick()
        runs = self.extra_runs()
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0][1], main)
        job = self.extra_jobs()[0]
        self.assertEqual(job.layer, "gate")
        self.assertEqual(job.timeout_s, 900)
        from jet.leases import KIND_PRIO
        prio = KIND_PRIO["bgextra"]
        self.assertEqual(prio, 3)
        print(f"\nBG_EXTRA_LAUNCH kind=bgnet sha={runs[0][1]} prio={prio} only={job.only} n={len(runs)}")
        # 沒跑 baseline 之前不會排：第一個開跑的一定是 baseline
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM runs ORDER BY id")]
        self.assertEqual(kinds[0], "baseline")

    def test_config_rejects_bad(self):
        base = {"git": {"remote": "x"}, "commands": {"test": ["t"]},
                "cores": {"pool": "0-7", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 1}}
        for bad in ([{"kind": "bgnet", "only": [], "cores": 3, "timeout_s": 900}],
                    [{"kind": "Bad!", "only": ["a"], "cores": 3, "timeout_s": 900}],
                    [{"kind": "bgnet", "only": ["a"], "cores": 0, "timeout_s": 900}],
                    [dict(EXTRA[0]), dict(EXTRA[0])], "x"):
            with self.assertRaises(config.ConfigError):
                config.parse(dict(base, workflow={"loop": {"extra": bad}}))
        self.assertEqual(config.parse(base).loop_extra, ())

    def test_dedup_and_head_change(self):
        s = self.mk2()
        m0 = self.repo.main
        for _ in range(4):
            s.tick()
        n_same = len(self.extra_runs())
        s._bg_extra_queue(m0)                                 # 同頭又跑完一輪 baseline：不重排
        store.set_meta(self.con, "loop_tested", "")          # 逼同頭再跑一輪 baseline
        for _ in range(4):
            s.tick()
        same_ok = len(self.extra_runs()) == n_same == 1
        # 換頭：舊頭排著還沒開跑的取消、新頭跑完 baseline 後排新頭
        store.set_meta(self.con, "bg_extra_pending", json.dumps({"bgnet": "old_head"}))
        self.repo.main = "m1"
        for _ in range(4):
            s.tick()
        runs = self.extra_runs()
        shas = [r[1] for r in runs]
        cancel_ok = "old_head" not in shas
        new_ok = shas == [m0, "m1"]
        ok = int(same_ok and cancel_ok and new_ok)
        print(f"\nBG_EXTRA_DEDUP ok={ok}")
        self.assertEqual(ok, 1, (n_same, shas))

    def test_yield_and_never_elevated(self):
        s = self.mk2()
        # 1) 有 normal 租約在排頭等核：bgnet 不開跑
        hog = ops.apply(self.con, "lease", {"owner": "hog", "cores": 7, "est_s": 10000, "max_s": 10000}, "t", self.now[0])["id"]
        store.set_meta(self.con, "bg_extra_pending", json.dumps({"bgnet": self.repo.main}))
        normal = ops.apply(self.con, "lease", {"owner": "n", "cores": 4, "est_s": 60, "prio": "normal"}, "t", self.now[0])["id"]
        for _ in range(3):
            s.tick()
        yielded = not self.extra_runs()
        # 2) 背景整輪逾期被抬成 normal：bgnet 不在升級名單、開跑的優先序仍是 3
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 3 * 3600))
        elev = s._loop_elevated_kinds()
        not_elev = "bgextra" not in elev
        ops.apply(self.con, "lease-release", {"id": hog}, "t", self.now[0])
        ops.apply(self.con, "lease-release", {"id": normal}, "t", self.now[0])
        prios = []
        orig = s._acquire

        def spy(n, threads=None, seg=None, prio=None):
            prios.append(prio)
            return orig(n, threads, seg, prio=prio)
        s._acquire = spy
        store.set_meta(self.con, "loop_tested", self.repo.main)     # baseline 已測過，只剩加項
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0]))
        s.leases.step()
        s._extra_step()
        launched_bg = bool(self.extra_runs()) and prios and prios[-1] == PRIOS["background"]
        ok = int(yielded and not_elev and bool(launched_bg))
        print(f"\nBG_EXTRA_YIELD ok={ok}")
        self.assertEqual(ok, 1, (yielded, elev, prios))

    def test_result_and_notify_no_block(self):
        s = self.mk2()
        posted = []
        s.item_results_poster = lambda *a, **k: posted.append(a)
        rows_seen = []
        from jet import item_results as ir
        orig = ir.build_rows

        def spy(*a, **k):
            r = orig(*a, **k)
            rows_seen.extend(r)
            return r
        ir.build_rows = spy
        self.addCleanup(setattr, ir, "build_rows", orig)
        self.repo.main_red = {ONLY}
        self.repo.add("a")
        for _ in range(3):
            s.tick()
        self.approve_all("a")
        for _ in range(30):
            s.tick()
        src = {r["source"] for r in rows_seen}
        posted_ok = int("bg_extra:bgnet" in src)
        ev = [json.loads(r[0]) for r in self.con.execute("SELECT detail FROM events WHERE kind='bg_extra_red'")]
        notify = sum(1 for d in ev if d["main_sha"] == "m0")       # 每個頭紅一次發一則
        self.assertTrue(s._extra_done(self.repo.main))
        block = int("a" not in self.merged())
        print(f"\nBG_EXTRA_RESULT posted={posted_ok} notify={notify} block={block}")
        self.assertEqual((posted_ok, notify, block), (1, 1, 0), src)


if __name__ == "__main__":
    unittest.main()
