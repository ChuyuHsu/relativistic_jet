"""排頭配不到核時：記下它在等什麼；後面配得到的小單先跑（回填）；長單不回填；排頭等太久就停止回填（防餓死）。"""
import unittest

from tests.test_leases import LeaseBase


class BackfillTest(LeaseBase):
    def setup_blocked(self, **lim):
        lim.setdefault("lease_heartbeat_s", 0)
        self.mk(**lim)
        self.hog = self.op("lease", owner="hog", cores=6, est_s=6000, max_s=6000)["id"]
        self.s.tick()                                               # 8 顆占 6 顆，空 2 顆
        self.head = self.op("lease", owner="big", cores=4, est_s=60)["id"]

    def st(self, lid):
        return self.lease(lid)["status"]

    def test_backfill_small_behind_blocked_head(self):
        self.setup_blocked()
        small = self.op("lease", owner="small", cores=1, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.st(small), "granted")                 # 當輪就跑，不被排頭擋
        self.assertEqual(self.st(self.head), "waiting")
        info = self.s.leases.info()
        self.assertEqual(info["head"]["id"], self.head)
        self.assertEqual(info["free_units"], 1)
        self.assertIn("只空 2 顆", info["head"]["why"])
        ev = [r[0] for r in self.con.execute("SELECT detail FROM events WHERE kind='lease_head_blocked'")]
        self.assertEqual(len(ev), 1)
        self.assertIn(f"#{self.head}", ev[0])
        self.s.tick()
        self.s.tick()
        n = self.con.execute("SELECT COUNT(*) FROM events WHERE kind='lease_head_blocked'").fetchone()[0]
        self.assertEqual(n, 2)                                      # 原因變了（空 2→1）才多記一行，之後不洗版

    def test_backfill_skips_long_lease(self):
        self.setup_blocked()
        long_ = self.op("lease", owner="long", cores=1, est_s=600, max_s=2000)["id"]
        self.s.tick()
        self.assertEqual(self.st(long_), "waiting")                 # max_s 超過 lease_backfill_max_s（900）

    def test_backfill_stops_after_hold(self):
        self.setup_blocked()
        self.s.tick()                                               # 排頭開始等
        self.now += 301                                             # 超過 lease_backfill_hold_s（300）
        small = self.op("lease", owner="small", cores=1, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.st(small), "waiting")                 # 核留給排頭
        self.assertFalse(self.s.leases.info()["head"]["backfill"])
        self.op("lease-release", id=self.head)                      # 排頭換人：重新起算
        self.s.tick()
        self.assertEqual(self.st(small), "granted")

    def test_block_prio_unchanged(self):
        self.setup_blocked()
        self.op("lease-release", id=self.head)
        urgent = self.op("lease", owner="u", cores=4, est_s=60, prio="urgent")["id"]
        small = self.op("lease", owner="small", cores=1, est_s=60, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.st(small), "granted")
        self.assertEqual(self.st(urgent), "waiting")
        self.assertTrue(self.s.leases.blocks("selftest"))           # urgent 排頭照樣擋排隊器自家工作
        self.assertTrue(self.s.leases.blocks("nightly"))
        self.op("lease-release", id=urgent)
        normal = self.op("lease", owner="n", cores=4, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.st(normal), "waiting")
        self.assertFalse(self.s.leases.blocks("selftest"))          # normal 排頭不擋自測、擋完整層
        self.assertTrue(self.s.leases.blocks("nightly"))

    def test_lower_prio_not_backfilled(self):
        self.setup_blocked()
        bg = self.op("lease", owner="bg", cores=1, est_s=60, prio="background")["id"]
        self.s.tick()
        self.assertEqual(self.st(bg), "waiting")                    # 優先序比排頭低的不插隊


if __name__ == "__main__":
    unittest.main()
