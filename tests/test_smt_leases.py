"""租約單位＝執行緒（SMT）：兩張單填滿同一顆實體核、同張單的多條先攤不同核、
--whole 獨佔整顆、只放自己的執行緒、換版接管、保留核不授予、回填照執行緒算。"""
import os
import tempfile
import unittest

from jet import config, db, leases, ops
from jet.cores import PhysicalPool
from jet.scheduler import Scheduler
from tests.fakes import FakeRepo, FakeExecutor

# 2 路×8 實體核×2 執行緒：cpu n 與 n+8 是同一個實體核
TOPO = {c: frozenset((c % 8, c % 8 + 8)) for c in range(16)}


class Base(unittest.TestCase):
    def mk(self, pool="0-15", lease_unit="thread", **lim):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        limits = {"batch_max": 4, "lease_heartbeat_s": 100, "lease_grace_s": 5, "lease_aging_s": 0}
        limits.update(lim)
        d = {"git": {"remote": "x"}, "paths": {"state_dir": os.path.join(self.t.name, "st")},
             "cores": {"pool": pool, "selftest_cores": 1, "batch_cores": 1, "unit": "physical",
                       "lease_unit": lease_unit},
             "commands": {"test": ["t"]}, "limits": limits,
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}, "policy": {"order": "review_first"}}
        self.cfg = config.parse(d)
        self.con = db.connect(os.path.join(self.t.name, "a.sqlite"))
        self.addCleanup(self.con.close)
        self.now = 1000.0
        self.repo = FakeRepo()
        self.ex = FakeExecutor(self.repo, delay=50)
        self.s = self._sched()
        return self.s

    def _sched(self):
        s = Scheduler(self.cfg, self.con, self.repo, self.ex, clock=lambda: self.now,
                      foreign_busy=lambda cores, pgids: set())
        s.pool = PhysicalPool(self.cfg.pool, self.cfg.threads, TOPO)   # 模擬這台機器的拓撲
        return s

    def op(self, action, **args):
        return ops.apply(self.con, action, args, "t", self.now)

    def lease(self, lid):
        return leases.query(self.con, lid)


class PackTest(Base):
    def test_two_single_thread_leases_share_one_physical_core(self):
        self.mk()
        a = self.op("lease", owner="a", cores=1, est_s=60)["id"]
        b = self.op("lease", owner="b", cores=1, est_s=60)["id"]
        self.s.tick()
        ca, cb = set(self.lease(a)["cores"]), set(self.lease(b)["cores"])
        self.assertEqual((len(ca), len(cb)), (1, 1))
        self.assertEqual({c % 8 for c in ca}, {c % 8 for c in cb})   # 同一顆實體核
        self.assertNotEqual(ca, cb)                                  # 不同執行緒

    def test_multi_thread_lease_spreads_before_reusing_a_core(self):
        p = PhysicalPool(range(16), "all", TOPO)
        got = p.acquire_threads(3)
        self.assertEqual(len(got), 3)
        self.assertEqual(len({c % 8 for c in got}), 3)               # 三條在三個不同實體核

    def test_whole_lease_takes_both_threads(self):
        self.mk()
        w = self.op("lease", owner="w", cores=1, est_s=60, whole=True)["id"]
        n = self.op("lease", owner="n", cores=1, est_s=60)["id"]
        self.s.tick()
        cw, cn = set(self.lease(w)["cores"]), set(self.lease(n)["cores"])
        self.assertEqual(len(cw), 2)                                  # 整顆：兩條執行緒都是它的
        self.assertEqual(len({c % 8 for c in cw}), 1)                # 同一顆實體核的兩條
        self.assertFalse(cn & cw)

    def test_release_frees_only_own_thread(self):
        self.mk()
        a = self.op("lease", owner="a", cores=1, est_s=60)["id"]
        b = self.op("lease", owner="b", cores=1, est_s=60)["id"]
        self.s.tick()
        core = {c % 8 for c in self.lease(a)["cores"]}
        self.op("lease-release", id=a)
        self.s.tick()
        self.assertEqual({c % 8 for c in self.lease(b)["cores"]}, core)   # b 還在同一顆核上
        self.assertEqual(len(self.s.pool.busy), 1)                          # 只放掉一條

    def test_whole_is_exclusive_after_release(self):
        self.mk()
        w = self.op("lease", owner="w", cores=1, est_s=60, whole=True)["id"]
        self.s.tick()
        self.op("lease-release", id=w)
        self.s.tick()
        self.assertEqual(len(self.s.pool.busy), 0)


class ModeTest(Base):
    def test_default_is_thread_and_physical_switch(self):
        self.mk()
        self.assertEqual(self.cfg.lease_unit, "thread")
        self.mk(lease_unit="physical")
        r = self.op("lease", owner="a", cores=1, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(len(self.lease(r)["cores"]), 2)              # 舊語意：1 顆實體核

    def test_bad_lease_unit_rejected(self):
        with self.assertRaises(config.ConfigError):
            config.parse({"git": {"remote": "x"}, "commands": {"test": ["t"]},
                          "cores": {"pool": "0-15", "lease_unit": "nope"}})

    def test_too_big_cancelled(self):
        self.mk()
        r = self.op("lease", owner="a", cores=99, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "cancelled")        # 16 條執行緒的池

    def test_whole_bad_value_rejected(self):
        self.mk()
        with self.assertRaises(ops.OpError):
            self.op("lease", owner="a", cores=1, est_s=60, whole="yes")


class RestartTest(Base):
    def test_thread_leases_survive_restart(self):
        self.mk()
        a = self.op("lease", owner="a", cores=1, est_s=600)["id"]
        b = self.op("lease", owner="b", cores=1, est_s=600)["id"]
        self.s.tick()
        ca, cb = self.lease(a)["cores"], self.lease(b)["cores"]
        self.s = self._sched()                                        # 換版：新的排隊器
        self.s.tick()
        self.assertEqual(self.lease(a)["status"], "granted")
        self.assertEqual(self.lease(b)["status"], "granted")          # 同核兩張都接得回來
        self.assertTrue(set(ca) <= self.s.pool.busy and set(cb) <= self.s.pool.busy)

    def test_whole_lease_survives_restart(self):
        self.mk()
        w = self.op("lease", owner="w", cores=1, est_s=600, whole=True)["id"]
        self.s.tick()
        cw = self.lease(w)["cores"]
        self.s = self._sched()
        self.s.tick()
        self.assertEqual(self.lease(w)["status"], "granted")
        self.assertTrue(set(cw) <= self.s.pool.busy)


class ReservedTest(Base):
    def test_reserved_core_never_granted(self):
        # 核 0（與兄弟 8）保留給使用者：池裡放 0-15，但 0/8 這顆不給租約
        self.mk(pool="0-15")
        self.s.pool = PhysicalPool(range(1, 16), "all", TOPO)          # 模擬 0 不在池裡
        ids = [self.op("lease", owner="x", cores=1, est_s=60)["id"] for _ in range(7)]
        self.s.tick()
        got = {c for lid in ids if self.lease(lid)["cores"] for c in self.lease(lid)["cores"]}
        self.assertEqual(len(got), 7)
        self.assertFalse({0, 8} & got)


class BackfillThreadTest(Base):
    def test_small_backfills_behind_big_head_in_thread_mode(self):
        self.mk(lease_reservation=False)     # 舊回填路徑才有此行為；預設預約路徑見 test_gate_queue
        hog = self.op("lease", owner="hog", cores=15, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        small = self.op("lease", owner="small", cores=1, est_s=10, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")
        self.assertEqual(self.lease(small)["status"], "granted")       # 只剩 1 條，先給不拖晚大單的小單


class RollbackTest(unittest.TestCase):
    """熱修（v85 線上實例）：核不夠整筆退回時，只能放自己剛拿到的執行緒，
    不准用整顆 release 把半忙實體核上別人的執行緒也清成空（會重複配發給下一張）。"""

    def test_failed_acquire_keeps_other_holders_thread(self):
        p = PhysicalPool(range(16), "all", TOPO)
        a = p.acquire_threads(1)                       # 半顆：拿一條，兄弟還空著
        self.assertEqual(len(a), 1)
        busy_before = set(p.busy)
        got = p.acquire_threads(16)                    # 只剩 15 條 → 整筆不給
        self.assertEqual(got, [])
        self.assertEqual(set(p.busy), busy_before)     # A 的執行緒還在 busy，沒有被回滾清掉
        c = p.acquire_threads(1)                       # 下一張拿到的是別條（A 的兄弟），不是 A 那條
        self.assertEqual(len(c), 1)
        self.assertNotEqual(set(c), set(a))
        self.assertEqual(set(p.busy), busy_before | set(c))
        p.release_threads(a)
        self.assertTrue(set(a).isdisjoint(p.busy))
        self.assertFalse(set(c) & set(a))

    def test_failed_whole_acquire_grants_nothing(self):
        p = PhysicalPool(range(16), "all", TOPO)
        a = p.acquire_threads(1)
        busy_before = set(p.busy)
        self.assertEqual(p.acquire_threads(8, whole=True), [])   # 只剩 7 顆完整的 → 不部分給
        self.assertEqual(set(p.busy), busy_before)


class ChurnTest(unittest.TestCase):
    """壓力：隨機申請／釋放上千次（執行緒與整顆混用），全程沒有任何一條執行緒同時屬於兩張。"""

    def test_no_thread_double_held(self):
        import random
        rng = random.Random(20261214)
        p = PhysicalPool(range(16), "all", TOPO)
        held = {}          # 執行緒 → 持有代號
        live = []          # [(代號, [執行緒…], whole)]
        seq = 0
        for _ in range(4000):
            if live and rng.random() < 0.45:
                i = rng.randrange(len(live))
                owner, threads, whole = live.pop(i)
                for t in threads:
                    self.assertEqual(held.pop(t), owner)
                if whole:
                    p.release(threads)                 # 整顆語意：放整個實體核（自己持有的那幾顆）
                else:
                    p.release_threads(threads)
            else:
                whole = rng.random() < 0.25
                n = rng.randint(1, 4)
                got = p.acquire_threads(n, whole=whole)
                if not got:
                    continue
                seq += 1
                for t in got:
                    self.assertNotIn(t, held, f"執行緒 {t} 同時屬於兩張（第 {seq} 張）")
                    held[t] = seq
                live.append((seq, list(got), whole))
            self.assertEqual({t for _, ts, _ in live for t in ts}, set(p.busy))   # 帳與池一致


class SpecWholeTest(unittest.TestCase):
    def test_parse_spec_whole(self):
        from jet.jetjobs import parse_spec, SpecError
        cfg = config.parse({"git": {"remote": "x"}, "commands": {"test": ["t"]},
                            "cores": {"pool": "0-15"}})
        spec = parse_spec('{"cmd": "x", "cores": 1, "est_s": 5, "whole": true}', cfg)
        self.assertTrue(spec["whole"])
        self.assertFalse(parse_spec('{"cmd": "x", "cores": 1, "est_s": 5}', cfg)["whole"])
        with self.assertRaises(SpecError):
            parse_spec('{"cmd": "x", "cores": 1, "est_s": 5, "whole": 1}', cfg)


if __name__ == "__main__":
    unittest.main()
