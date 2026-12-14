"""背景整輪共用池＋大單預約：預約圈具體執行緒／實體核、圈外照派圈內不放、
圈滿原樣開跑、大單在小單洪流中不餓死、同時只圈一張、--whole 圈整顆、背景整輪防餓死升 normal、
共用池時 baseline 不受分段與 one_thread 限制、perf 記錄只記不擋歸還。"""
import json
import unittest

from jet import config, ops, store
from jet.cores import PhysicalPool
from tests.test_leases import LeaseBase
from tests.test_scheduler import Base as SchedBase
from tests.test_smt_leases import Base as SmtBase, TOPO


class ReservationLogicalTest(LeaseBase):
    """邏輯核池（0-7）上的執行緒預約。"""

    def test_reserved_set_is_earliest_free_and_grants_exactly(self):
        self.mk()
        short = self.op("lease", owner="short", cores=3, est_s=100)["id"]
        long = self.op("lease", owner="long", cores=3, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="urgent")["id"]
        self.now += 10
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")
        self.assertEqual(self.s.leases.reserved_id, big)
        reserved = list(self.s.leases.reserved_cores)
        self.assertEqual(len(reserved), 4)
        self.assertEqual(self.s.leases.reserved_predicted, 1100.0)      # short 的 granted_at(1000)+est(100)
        self.assertFalse(set(reserved) & set(self.lease(long)["cores"]))   # 不圈 long 的核（要等更久）
        self.assertEqual(len(set(reserved) & set(self.lease(short)["cores"])), 2)
        self.op("lease-release", id=short)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")
        self.assertEqual(set(self.lease(big)["cores"]), set(reserved))     # 圈滿開跑：原樣給，不重挑

    def test_reserved_owner_uses_other_freed_cores_without_waiting_for_its_set(self):
        self.mk()
        short = self.op("lease", owner="short", cores=3, est_s=100)["id"]
        long = self.op("lease", owner="long", cores=3, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, big)              # 圈的是 free＋short 的核
        self.op("lease-release", id=long)                             # 別的核先空出來，圈內的 short 還在跑
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")        # 不用等圈內那組全空就開跑

    def test_same_prio_small_does_not_enter_reserved_circle(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, big)
        reserved = set(self.s.leases.reserved_cores)
        small = self.op("lease", owner="small", cores=1, est_s=10, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.lease(small)["status"], "waiting")      # 同級小單：空的執行緒都在圈裡，不准進
        self.assertEqual(self.lease(small)["cores"], [])
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")
        self.assertEqual(set(self.lease(big)["cores"]), reserved)     # 圈沒被同級小單偷走，原樣開跑

    def test_strictly_higher_prio_small_may_enter_reserved_circle(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="normal")["id"]
        self.s.tick()
        reserved = set(self.s.leases.reserved_cores)
        urg = self.op("lease", owner="urg", cores=1, est_s=10, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.lease(urg)["status"], "granted")        # 嚴格更高優先序可以進圈
        self.assertTrue(set(self.lease(urg)["cores"]) <= reserved)

    def test_same_prio_flood_does_not_delay_big_head(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="normal")["id"]
        self.s.tick()
        reserved = set(self.s.leases.reserved_cores)
        smalls = []
        for i in range(10):                                          # 持續湧入同級小單
            smalls.append(self.op("lease", owner=f"s{i}", cores=1, est_s=600, prio="normal")["id"])
            self.now += 10
            self.s.tick()
            self.assertEqual(self.lease(smalls[-1])["status"], "waiting")
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")        # 大單在界內（hog 一放就開跑）且原樣拿圈
        self.assertEqual(set(self.lease(big)["cores"]), reserved)

    def test_only_one_reservation_at_a_time(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=1000)["id"]
        self.s.tick()
        big1 = self.op("lease", owner="big1", cores=4, est_s=60, prio="urgent")["id"]
        big2 = self.op("lease", owner="big2", cores=4, est_s=60, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, big1)              # 只圈有效優先序最高的那張
        self.assertEqual(set(self.s.pool.reserved), set(self.s.leases.reserved_cores))
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big1)["status"], "granted")

    def test_reservation_switches_to_higher_priority_waiter(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=8, est_s=1000)["id"]
        self.s.tick()
        normal = self.op("lease", owner="n", cores=8, est_s=60, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, normal)
        urgent = self.op("lease", owner="u", cores=8, est_s=60, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, urgent)          # 更高優先序出現就改圈它

    def test_big_head_inside_small_blocked_and_never_starves(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        smalls = []
        for i in range(10):                                          # 一直有小單湧入
            smalls.append(self.op("lease", owner=f"s{i}", cores=1, est_s=10, prio="background")["id"])
            self.now += 10
            self.s.tick()
            self.assertEqual(self.lease(smalls[-1])["status"], "waiting")   # 圈內（空的 2 條都在圈裡）不放新工作
            self.assertEqual(self.lease(big)["status"], "waiting")
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")       # 小單洪流中大單照樣第一個拿到
        for s in smalls:
            self.assertEqual(self.lease(s)["status"], "waiting")


class ReservationWholeTest(SmtBase):
    """實體核池（2 路 × 8 核 × 2 執行緒）上 --whole 的整顆預約：圈外有半顆核可派小單。"""

    def _setup(self):
        self.mk()
        hog_a = self.op("lease", owner="hogA", cores=1, est_s=1000, whole=True)["id"]
        self.s.tick()
        hog_b = self.op("lease", owner="hogB", cores=12, est_s=1000)["id"]
        self.s.tick()
        self.assertEqual(len(self.lease(hog_a)["cores"]), 2)
        self.assertEqual(len(self.lease(hog_b)["cores"]), 12)
        return hog_a, hog_b

    def test_whole_reservation_outside_granted_inside_whole_waits(self):
        hog_a, hog_b = self._setup()
        big = self.op("lease", owner="big", cores=1, est_s=60, prio="urgent", whole=True)["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")
        self.assertEqual(self.s.leases.reserved_id, big)
        reserved = set(self.s.leases.reserved_cores)
        self.assertEqual(len(reserved), 2)                            # 整顆：圈的是同一實體核的兩條執行緒
        self.assertEqual(len({c % 8 for c in reserved}), 1)
        small_t = self.op("lease", owner="smallT", cores=1, est_s=10, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(small_t)["status"], "granted")    # 圈外半顆核照常派
        self.assertFalse(set(self.lease(small_t)["cores"]) & reserved)
        small_w = self.op("lease", owner="smallW", cores=1, est_s=10, prio="background", whole=True)["id"]
        self.s.tick()
        self.assertEqual(self.lease(small_w)["status"], "waiting")    # 圈內沒有任何空的整顆核，不放
        self.op("lease-release", id=hog_a)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")        # 圈的那顆一空出來就原樣給它
        self.assertEqual(set(self.lease(big)["cores"]), reserved)
        self.assertEqual(self.lease(small_w)["status"], "waiting")    # 還沒有空的整顆核

    def test_whole_big_never_starves_with_continuous_outside_smalls(self):
        hog_a, hog_b = self._setup()
        big = self.op("lease", owner="big", cores=1, est_s=60, prio="urgent", whole=True)["id"]
        self.s.tick()
        for i in range(6):
            self.op("lease", owner=f"flood{i}", cores=1, est_s=10, prio="background")
            self.now += 5
            self.s.tick()
            self.assertEqual(self.lease(big)["status"], "waiting")
        self.op("lease-release", id=hog_a)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")        # 圈外小單再多也不拖晚圈內的大單

    def test_thread_reservation_exact_on_physical_pool(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=15, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")
        reserved = list(self.s.leases.reserved_cores)
        self.assertEqual(len(reserved), 8)
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")
        self.assertEqual(set(self.lease(big)["cores"]), set(reserved))

    def test_failed_acquire_does_not_release_other_tenants_thread(self):
        # 預約排除下拿不夠數量時回退：不能把別人那條執行緒一起放掉
        p = PhysicalPool(range(16), "all", TOPO)
        a = p.acquire_threads(1)
        p.set_reserved([c for c in range(16) if c not in p.busy][:4], prio=0)
        got = p.acquire_threads(14, prio=3)                           # 圈外只剩 11 條：整筆不給
        self.assertEqual(got, [])
        self.assertTrue(set(a) <= p.busy)                             # 別人那條沒被放掉


class UnifiedBackgroundTest(SchedBase):
    def _mk_pool(self, **cores_over):
        cores = {"unit": "physical", "pool": "0-15", "selftest_cores": 2, "batch_cores": 4,
                 "reserve_for_selftest": 8, "one_thread_kinds": ["baseline", "loopprobe", "nightly"],
                 "background": "12-15"}
        cores.update(cores_over)
        s = self.mk(cores=cores)
        s.pool = PhysicalPool(self.cfg.pool, self.cfg.threads, TOPO, background=self.cfg.background)
        return s

    def test_unified_baseline_ignores_segment_and_one_thread(self):
        s = self._mk_pool()
        main = self.repo.main_sha()
        self.assertTrue(s._launch("baseline", "gate", main, 2, 100, base_sha=main))
        got = set(self.ex.started[-1].cores)
        self.assertEqual(len(got), 4)                                  # 2 顆實體核、兩條執行緒都給，不再 one_thread
        self.assertTrue(got & {0, 8, 1, 9})                            # 拿得到背景段以外的核（共用池）

    def test_unified_off_restores_segment_and_one_thread(self):
        s = self._mk_pool(background_unified=False)
        main = self.repo.main_sha()
        self.assertTrue(s._launch("baseline", "gate", main, 2, 100, base_sha=main))
        got = set(self.ex.started[-1].cores)
        self.assertEqual(got, {4, 5})                                  # 背景段前兩顆、各一條


class ElevationTest(SchedBase):
    def mk2(self, **over):
        wf = over.pop("workflow", {"mode": "direct_merge", "loop": {"enabled": True}})
        s = self.mk(workflow=wf, **over)
        self.now = [1000.0]
        s.clock = lambda: self.now[0]
        return s

    def test_stale_baseline_elevated_fresh_not(self):
        s = self.mk2()
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 3 * 3600))
        self.assertIn("baseline", s._loop_elevated_kinds())            # 超過 2 小時上限
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 60))
        self.assertNotIn("baseline", s._loop_elevated_kinds())         # 剛完成不久

    def test_bisect_and_rerun_rounds_elevated_directly(self):
        s = self.mk2(workflow={"mode": "direct_merge", "loop": {"enabled": True, "rerun_green_until": 3}})
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["t"], "cands": ["a", "b"], "lo": -1, "hi": 1, "phase": "bisect", "queue": [], "red_sha": "x"}))
        self.assertIn("loopprobe", s._loop_elevated_kinds())           # main 紅二分直接 normal
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["t"], "cands": ["a", "b"], "lo": -1, "hi": 1, "phase": "triage", "queue": [], "red_sha": "x"}))
        self.assertNotIn("loopprobe", s._loop_elevated_kinds())        # triage 等看板回報：沒探測要派，不升也不封鎖
        store.set_meta(self.con, "loop_bisect", "")
        s.main = self.repo.main
        store.set_meta(self.con, "loop_tested", self.repo.main)
        store.set_meta(self.con, "loop_green", self.repo.main)
        store.set_meta(self.con, "loop_streak", "1")
        self.assertIn("baseline", s._loop_elevated_kinds())            # 湊滿 3 輪前的重跑輪直接 normal

    def test_interval_redispatches_baseline(self):
        s = self.mk2(workflow={"mode": "direct_merge", "loop": {"enabled": True, "interval_s": 1800}})
        s.main = self.repo.main
        store.set_meta(self.con, "loop_tested", self.repo.main)
        store.set_meta(self.con, "loop_green", self.repo.main)
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 100))
        self.assertFalse(s._loop_baseline_due())
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 2000))
        self.assertTrue(s._loop_baseline_due())
        s._loop_step()
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM runs WHERE status='running'")]
        self.assertIn("baseline", kinds)

    def test_elevated_hold_blocks_normal_lease_but_not_urgent(self):
        s = self.mk2(cores={"pool": "0-7", "selftest_cores": 2, "batch_cores": 2, "reserve_for_selftest": 2})
        hog = ops.apply(self.con, "lease", {"owner": "hog", "cores": 7, "est_s": 10000, "max_s": 10000}, "t", self.now[0])["id"]
        s.tick()                                                       # 只剩 1 顆，baseline（要 2 顆）開不起來、在等核
        self.now[0] = 100000.0                                         # 跳到遠期：距上次完成（沒記過＝0）超過上限，整輪升 normal
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 3 * 3600))
        normal = ops.apply(self.con, "lease", {"owner": "n", "cores": 4, "est_s": 60, "prio": "normal"}, "t", self.now[0])["id"]
        urgent = ops.apply(self.con, "lease", {"owner": "u", "cores": 1, "est_s": 60, "prio": "urgent"}, "t", self.now[0])["id"]
        s.tick()
        self.assertEqual(s.leases.hold_prio, 2)                        # 背景整輪升到 normal
        self.assertEqual(self.con.execute("SELECT status FROM leases WHERE id=?", (normal,)).fetchone()[0], "waiting")
        self.assertEqual(self.con.execute("SELECT status FROM leases WHERE id=?", (urgent,)).fetchone()[0], "granted")
        ops.apply(self.con, "lease-release", {"id": hog}, "t", self.now[0])
        for _ in range(3):
            s.tick()
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM runs")]
        self.assertIn("baseline", kinds)                               # 核一空出來背景整輪先開跑（跑很快、這時可能已跑完）


    def test_triage_wait_idle_machine_grants_background_lease_immediately(self):
        # 線上教訓的模擬樣本：二分 triage 等看板回報期間、機器全空，單張背景小單要立刻派出，不能被 hold 擋住
        s = self.mk2(cores={"pool": "0-7", "selftest_cores": 2, "batch_cores": 2, "reserve_for_selftest": 2})
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["t"], "cands": ["a", "b"], "lo": -1, "hi": 1, "phase": "triage",
             "queue": [], "red_sha": self.repo.main, "deadline": self.now[0] + 900}))
        lid = ops.apply(self.con, "lease", {"owner": "bg1", "cores": 1, "est_s": 60, "prio": "background"},
                        "t", self.now[0])["id"]
        s.tick()
        self.assertIsNone(s.leases.hold_prio)
        self.assertEqual(self.con.execute("SELECT status FROM leases WHERE id=?", (lid,)).fetchone()[0], "granted")


class WideForeignPinTest(LeaseBase):
    """整機大多空、排頭是 whole 大單、後面一堆同級 1 執行緒單，外加一個把整池都釘住的外人行程
    （presubmit.py 經 cpu_bind 綁整池那種）：不該全場停擺（線上實例 2026-12-14 v90）。"""

    def test_wide_foreign_pin_does_not_stall_empty_machine(self):
        self.mk()
        self.s.foreign_busy = lambda cores, pgids: set(cores)          # 外人把整池釘住（96 核全標忙）
        big = self.op("lease", owner="bigwhole", cores=3, est_s=60, prio="normal", whole=True)["id"]
        smalls = [self.op("lease", owner=f"s{i}", cores=1, est_s=60, prio="normal")["id"] for i in range(5)]
        for _ in range(5):
            self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")
        for s in smalls:
            self.assertEqual(self.lease(s)["status"], "granted")
        seen = {}
        for lid in [big] + smalls:                                     # 零重複配發
            for c in self.lease(lid)["cores"]:
                self.assertNotIn(c, seen)
                seen[c] = lid

    def test_narrow_foreign_pin_still_blocks_its_cores(self):
        self.mk()
        self.s.foreign_busy = lambda cores, pgids: {0}                 # 窄釘（只釘 1 顆）照舊要避開
        big = self.op("lease", owner="all", cores=8, est_s=60, prio="normal")["id"]
        small = self.op("lease", owner="one", cores=1, est_s=60, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")         # 要全部 8 條的單被窄釘擋住
        self.assertEqual(self.lease(small)["status"], "granted")
        self.assertNotIn(0, self.lease(small)["cores"])


class PerfRecordTest(SchedBase):
    def test_perf_record_failure_does_not_block_core_release(self):
        s = self.mk()
        main = self.repo.main_sha()
        self.assertTrue(s._launch("baseline", "gate", main, 2, 100, base_sha=main))
        rid, job = next(iter(s.jobs.items()))
        cores = set(job.cores)

        def boom(j):
            raise RuntimeError("模擬記錄失敗")

        s._record_item_times = boom
        s._release_job(rid, "pass")
        self.assertFalse(cores & s.pool.busy)                          # 記錄炸了核照樣還
        self.assertEqual(self.con.execute("SELECT status FROM runs WHERE id=?", (rid,)).fetchone()[0], "pass")


class ConfigGateQueueTest(unittest.TestCase):
    def test_defaults(self):
        cfg = config.parse({"git": {"remote": "x"}, "commands": {"test": ["t"]}, "cores": {"pool": "0-15"}})
        self.assertTrue(cfg.background_unified)
        self.assertTrue(cfg.lease_reservation)
        self.assertEqual(cfg.loop_max_stale_s, 7200)
        self.assertEqual(cfg.loop_interval_s, 0)
        cfg2 = config.parse({"git": {"remote": "x"}, "commands": {"test": ["t"]},
                             "cores": {"pool": "0-15", "background_unified": False},
                             "limits": {"lease_reservation": False},
                             "workflow": {"mode": "direct_merge", "loop": {"interval_s": 1800, "max_stale_s": 0}}})
        self.assertFalse(cfg2.background_unified)
        self.assertFalse(cfg2.lease_reservation)
        self.assertEqual((cfg2.loop_interval_s, cfg2.loop_max_stale_s), (1800, 0))


if __name__ == "__main__":
    unittest.main()
