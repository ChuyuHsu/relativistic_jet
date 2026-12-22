"""資源池租約：宣告核數與時間、排隊、配核、回收、逾時、排頭保留、換版接管。"""
import os
import tempfile
import unittest

from jet import config, db, leases, ops, store
from jet.cores import parse_cores
from jet.scheduler import Scheduler
from tests._pool import pool_cores
from tests.fakes import FakeRepo, FakeExecutor


class LeaseBase(unittest.TestCase):
    def mk(self, pool="0-7", **lim):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        limits = {"batch_max": 4, "lease_heartbeat_s": 100, "lease_grace_s": 5, "lease_aging_s": 0}
        limits.update(lim)
        d = {"git": {"remote": "x"}, "paths": {"state_dir": os.path.join(self.t.name, "st")},
             "cores": {"pool": pool, "selftest_cores": 2, "batch_cores": 2, "reserve_for_selftest": 8},
             "commands": {"test": ["t"]}, "limits": limits,
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}, "policy": {"order": "review_first"}}
        self.cfg = config.parse(d)
        self.path = os.path.join(self.t.name, "a.sqlite")
        self.con = db.connect(self.path)
        self.addCleanup(self.con.close)
        self.now = 1000.0
        self.repo = FakeRepo()
        self.ex = FakeExecutor(self.repo, delay=50)
        self.s = self._sched()
        return self.s

    def _sched(self):
        return Scheduler(self.cfg, self.con, self.repo, self.ex, clock=lambda: self.now,
                         foreign_busy=lambda cores, pgids: set())

    def op(self, action, **args):
        return ops.apply(self.con, action, args, "t", self.now)

    def lease(self, lid):
        return leases.query(self.con, lid)


class RequestTest(LeaseBase):
    def test_validation(self):
        self.mk()
        for bad in ({}, {"owner": "a"}, {"owner": "a", "cores": 0, "est_s": 5},
                    {"owner": "a", "cores": 1, "est_s": 5, "prio": "vip"}):
            with self.assertRaises(ops.OpError):
                self.op("lease", **bad)

    def test_grant_release(self):
        self.mk()
        r = self.op("lease", owner="S1", cores=3, est_s=60)
        self.assertEqual(r["status"], "waiting")
        self.s.tick()
        L = self.lease(r["id"])
        self.assertEqual(L["status"], "granted")
        self.assertEqual(len(L["cores"]), 3)
        self.assertEqual(L["deadline"], self.now + 120)          # max_s 預設預估的兩倍
        self.assertTrue(set(L["cores"]) <= self.s.pool.busy)
        self.op("lease-release", id=r["id"])
        self.s.tick()
        self.assertFalse(set(L["cores"]) & self.s.pool.busy)
        self.assertEqual(self.lease(r["id"])["status"], "released")

    def test_never_shares_cores_and_queues(self):
        self.mk()
        a = self.op("lease", owner="a", cores=5, est_s=60)["id"]
        b = self.op("lease", owner="b", cores=5, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.lease(a)["status"], "granted")
        self.assertEqual(self.lease(b)["status"], "waiting")      # 只剩 3 顆
        self.op("lease-release", id=a)
        self.s.tick()
        self.assertEqual(self.lease(b)["status"], "granted")

    def test_priority_order(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=8, est_s=60)["id"]
        self.s.tick()
        n = self.op("lease", owner="n", cores=4, est_s=60, prio="normal")["id"]
        self.now += 1
        u = self.op("lease", owner="u", cores=4, est_s=60, prio="urgent")["id"]
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(u)["status"], "granted")       # 晚到但較優先
        self.assertEqual(self.lease(n)["status"], "granted")       # 還剩 4 顆，也給

    def test_head_of_line_blocks_lower(self):
        # 回填上線後：會拖晚大單的小單（預估結束晚於大單預計開始＝hog 結束時）仍被擋
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=60)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=4, est_s=60, prio="urgent")["id"]
        small = self.op("lease", owner="small", cores=1, est_s=600, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")
        self.assertEqual(self.lease(small)["status"], "waiting")   # 有 2 顆空，但不准插到排頭前
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")

    def test_aging(self):
        self.mk(lease_aging_s=100)
        hog = self.op("lease", owner="hog", cores=8, est_s=6000, max_s=6000)["id"]
        self.s.tick()
        old = self.op("lease", owner="old", cores=8, est_s=60, prio="normal")["id"]
        self.now += 250                                             # normal 2 → 等 250 秒升兩級 → 0
        new = self.op("lease", owner="new", cores=8, est_s=60, prio="selftest")["id"]
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(old)["status"], "granted")
        self.assertEqual(self.lease(new)["status"], "waiting")

    def test_background_never_ages(self):
        self.mk(lease_aging_s=900)
        hog = self.op("lease", owner="hog", cores=8, est_s=60000, max_s=60000)["id"]
        self.s.tick()
        bg = self.op("lease", owner="bg", cores=8, est_s=60, prio="background")["id"]
        self.now += 3 * 3600                                        # 等 3 小時仍是 background
        row = self.con.execute("SELECT * FROM leases WHERE id=?", (bg,)).fetchone()
        self.assertEqual(leases._eff_prio(row, self.now, 900), leases.PRIOS["background"])
        new = self.op("lease", owner="new", cores=8, est_s=60, prio="normal")["id"]
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(new)["status"], "granted")
        self.assertEqual(self.lease(bg)["status"], "waiting")

    def test_too_big_is_cancelled(self):
        self.mk()
        r = self.op("lease", owner="x", cores=99, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "cancelled")


class ReclaimTest(LeaseBase):
    def test_heartbeat_lost(self):
        self.mk()
        r = self.op("lease", owner="a", cores=2, est_s=1000)["id"]
        self.s.tick()
        self.now += 50
        self.op("lease-heartbeat", id=r)
        self.now += 90
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "granted")
        self.now += 20                                              # 心跳後 110 秒 > 100
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "lost")
        self.assertFalse(self.s.pool.busy)

    def test_expire_kills_group(self):
        self.mk(lease_heartbeat_s=0)
        killed = []
        leases._kill_group = lambda pg, sig: killed.append((pg, sig))
        self.addCleanup(lambda: setattr(leases, "_kill_group", ORIG_KILL))
        r = self.op("lease", owner="a", cores=2, est_s=10, max_s=10)["id"]
        self.s.tick()
        self.op("lease-heartbeat", id=r, pgid=4242)
        self.now += 11
        self.s.tick()
        self.assertEqual([k[0] for k in killed], [4242])            # 先 SIGTERM
        self.assertEqual(self.lease(r)["status"], "granted")        # 寬限期內核還占著
        self.now += 6
        self.s.tick()
        self.assertEqual(len(killed), 2)                            # 再 SIGKILL
        self.assertEqual(self.lease(r)["status"], "expired")
        self.assertFalse(self.s.pool.busy)

    def test_max_capped_by_config(self):
        self.mk(lease_max_s=100)
        r = self.op("lease", owner="a", cores=1, est_s=500)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["deadline"], self.now + 100)

    def test_restart_keeps_granted(self):
        self.mk()
        r = self.op("lease", owner="a", cores=3, est_s=600)["id"]
        self.s.tick()
        cores = self.lease(r)["cores"]
        self.s = self._sched()                                       # 換版：新的排隊器
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "granted")
        self.assertTrue(set(cores) <= self.s.pool.busy)


class UtilTest(LeaseBase):
    """用量：歸還時記實際 CPU 用量，太低記一筆資訊事件。"""

    def test_client_reported_low_util(self):
        self.mk()
        r = self.op("lease", owner="r1", cores=2, est_s=600)["id"]
        self.s.tick()
        n = len(self.lease(r)["cores"])                  # 邏輯核數
        self.now += 100
        self.op("lease-release", id=r, cpu_s=100 * n * 0.1)
        self.s.tick()
        L = self.lease(r)
        self.assertAlmostEqual(L["util"], 0.1, places=3)
        ev = self.con.execute("SELECT detail FROM events WHERE kind='lease_low_util'").fetchall()
        self.assertEqual(len(ev), 1)
        self.assertIn("r1", ev[0][0])
        st = leases.stats(self.con, 0)
        self.assertEqual((st[0]["owner"], st[0]["n"], st[0]["low"]), ("r1", 1, 1))

    def test_sampled_when_not_reported(self):
        self.mk(lease_heartbeat_s=0)
        orig = leases.sample_cpu
        leases.sample_cpu = lambda pg: 150.0
        self.addCleanup(lambda: setattr(leases, "sample_cpu", orig))
        r = self.op("lease", owner="r2", cores=1, est_s=600)["id"]
        self.s.tick()
        n = len(self.lease(r)["cores"])
        self.op("lease-heartbeat", id=r, pgid=777)
        self.now += 100
        self.s.tick()
        self.op("lease-release", id=r)
        self.s.tick()
        self.assertAlmostEqual(self.lease(r)["util"], round(min(150.0 / (100 * n), 1.0), 3), places=3)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM events WHERE kind='lease_low_util'").fetchone()[0], 0)

    def test_short_lease_not_flagged(self):
        self.mk()
        r = self.op("lease", owner="r3", cores=1, est_s=60)["id"]
        self.s.tick()
        self.now += 10
        self.op("lease-release", id=r, cpu_s=0)
        self.s.tick()
        self.assertEqual(self.lease(r)["util"], 0.0)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM events WHERE kind='lease_low_util'").fetchone()[0], 0)

    def test_bad_cpu_rejected(self):
        self.mk()
        r = self.op("lease", owner="r", cores=1, est_s=60)["id"]
        with self.assertRaises(ops.OpError):
            self.op("lease-release", id=r, cpu_s=-1)


class BackfillTest(LeaseBase):
    """回填：排頭大單等核時，不拖晚它的小單先派；等太久停回填，大單不餓死。"""

    def test_small_backfills_behind_big_head(self):
        self.mk(lease_reservation=False)     # 舊回填路徑（lease_reservation=false）才有此行為；預設改預約，見 test_gate_queue
        hog = self.op("lease", owner="hog", cores=6, est_s=1000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        small = self.op("lease", owner="small", cores=1, est_s=10, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "waiting")     # 核不夠（只剩 1 顆）
        self.assertEqual(self.lease(small)["status"], "granted")   # 預估很快結束，先派不拖晚大單
        self.assertFalse(set(self.lease(small)["cores"]) & set(self.lease(hog)["cores"]))

    def test_no_backfill_when_small_would_delay_head(self):
        self.mk(lease_reservation=False)
        hog = self.op("lease", owner="hog", cores=6, est_s=100)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        small = self.op("lease", owner="small", cores=1, est_s=500, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(small)["status"], "waiting")   # 會拖晚大單（大單在 hog 結束時就能開）

    def test_backfill_stops_after_max_wait_so_head_never_starves(self):
        self.mk(lease_reservation=False, lease_backfill_max_wait_s=100)
        hog = self.op("lease", owner="hog", cores=6, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        big = self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")["id"]
        self.now += 150                                            # 大單已等超過上限
        small = self.op("lease", owner="small", cores=1, est_s=10, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(small)["status"], "waiting")   # 停回填：空核留給大單
        self.op("lease-release", id=hog)
        self.s.tick()
        self.assertEqual(self.lease(big)["status"], "granted")     # 核一空出來大單先拿，不餓死
        self.assertEqual(self.lease(small)["status"], "waiting")

    def test_backfill_disabled_by_config(self):
        self.mk(lease_reservation=False, lease_backfill_max_wait_s=0)
        hog = self.op("lease", owner="hog", cores=6, est_s=1000)["id"]
        self.s.tick()
        self.op("lease", owner="big", cores=8, est_s=60, prio="urgent")
        small = self.op("lease", owner="small", cores=1, est_s=10, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.lease(small)["status"], "waiting")   # 關回填＝舊行為：排頭擋住全部


class InteropTest(LeaseBase):
    """和排隊器自己的工作共用同一個池。"""

    def _selftests_running(self):
        return [j for j in self.s.jobs.values() if j.kind == "selftest"]

    def test_selftest_and_lease_share_pool(self):
        self.mk()
        r = self.op("lease", owner="n", cores=6, est_s=600)["id"]
        self.s.tick()
        for n in "ab":
            self.repo.add(n)
        self.s.tick()
        for n in "ab":
            store.approve(self.con, n, "t")
        self.s.tick()
        self.s.tick()
        run = self._selftests_running()
        self.assertEqual(len(run), 1)                                # 剩 2 顆只夠一個自測
        L = set(self.lease(r)["cores"])
        self.assertFalse(L & set(run[0].cores))

    def test_urgent_lease_holds_back_selftests(self):
        self.mk()
        names = "abcdefgh"
        for n in names:
            self.repo.add(n)
        self.s.tick()
        for n in names:
            store.approve(self.con, n, "t")
        self.s.tick()
        self.s.tick()
        self.assertEqual(len(self._selftests_running()), 4)          # 8 顆全被自測占滿，還有 4 張在排
        for j in self._selftests_running():                          # a 先做完、b 再做完：中間只空出 2 顆
            j.handle.left = {"a": 5, "b": 15}.get(j.branch, 40)
        u = self.op("lease", owner="fix", cores=4, est_s=60, prio="urgent")["id"]
        started = set()
        for _ in range(300):
            self.s.tick()
            self.now += 1
            if self.lease(u)["status"] == "granted":
                break
            started |= {j.branch for j in self._selftests_running()}
        self.assertEqual(self.lease(u)["status"], "granted")         # 自測做完就先給它，不被新自測搶走
        self.assertTrue(started <= set("abcd"), started)             # 等待期間沒有新自測插隊

    def test_normal_lease_does_not_block_selftest(self):
        self.mk()
        hog = self.op("lease", owner="hog", cores=6, est_s=600)["id"]
        self.s.tick()
        self.op("lease", owner="n", cores=4, est_s=60, prio="normal")
        self.repo.add("a")
        self.s.tick()
        store.approve(self.con, "a", "t")
        self.s.tick()
        self.s.tick()
        self.assertEqual(len(self._selftests_running()), 1)          # 普通租約等核，不擋自測
        self.assertTrue(self.s.leases.block_prio is not None)


ORIG_KILL = leases._kill_group

if __name__ == "__main__":
    unittest.main()


class CliRunTest(unittest.TestCase):
    """端到端：HTTP 介面＋主迴圈＋`jet lease run`：排隊、拿核、釘核跑指令、結束歸還。"""

    def test_lease_run(self):
        import json as _json
        from jet import cli
        from tests.ops_helpers import Running, make_env
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = make_env(tmp.name)
        cfgd = env["cfg"]
        pool = pool_cores(4)
        cfgd["cores"] = {"pool": pool}              # 測試只用自己的核段（本機可用的核）
        with open(env["config"], "w", encoding="utf-8") as f:
            _json.dump(cfgd, f)
        os.makedirs(env["state"], exist_ok=True)

        def factory(cfg, con, wq):
            repo = FakeRepo()
            return Scheduler(cfg, con, repo, FakeExecutor(repo), foreign_busy=lambda cores, pgids: set())

        out = os.path.join(tmp.name, "aff.txt")
        with Running(env, factory) as r:
            rc = cli.main(["lease", "run", "--url", r.url, "--write-key-file", env["wk"], "--owner", "t",
                           "--cores", "2", "--est", "5", "--", "python3", "-c",
                           f"import os;open({out!r},'w').write(','.join(map(str,sorted(os.sched_getaffinity(0))))+'|'+os.environ.get('JET_CORES','')+'|'+os.environ.get('JET_NCORES',''))"])
            self.assertEqual(rc, 0)
            aff_s, jet_cores, jet_n = open(out).read().split("|")
            self.assertEqual(jet_cores, aff_s)                         # 指令拿得到租到的核（JET_CORES），跟實際綁的一樣
            self.assertEqual(jet_n, "2")
            aff = [int(x) for x in aff_s.split(",")]
            self.assertEqual(len(aff), 2)
            self.assertTrue(set(aff) <= set(parse_cores(pool)))
            from jet.client import Client
            rows = Client(r.url, write_key=env["write_key"]).get("/leases?all=1")
            self.assertEqual(rows[0]["status"], "released")
            self.assertIsNotNone(rows[0]["cpu_s"])                     # run 回報了實際 CPU 秒數
