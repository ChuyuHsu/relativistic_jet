"""群組排序：同優先序照群組第一次出現時間排（group 只當不透明字串）。
樣本：晚開工群組洪流 30 張不蓋先開工群組後到的單、urgent 不受群組影響、
無群組照舊 FIFO、群組開工時間重啟保留、格式驗收。"""
import unittest

from jet import ops
from tests.test_leases import LeaseBase


class GroupOrderTest(LeaseBase):
    def _seed_group(self, grp, owner):
        """送一張該群組的單並立刻歸還：群組開工時間＝這一刻。"""
        r = self.op("lease", owner=owner, cores=1, est_s=60, group=grp)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "granted")
        self.op("lease-release", id=r)
        self.s.tick()
        return r

    def test_flood30_early_group_late_arrival_first(self):
        self.mk()
        self._seed_group("alpha", "a0")                    # alpha 開工 t=1000
        self.now += 10
        self._seed_group("beta", "b0")                     # beta 開工 t=1010
        self.now += 10
        hog = self.op("lease", owner="hog", cores=8, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        self.assertEqual(self.lease(hog)["status"], "granted")
        flood = [self.op("lease", owner=f"b{i}", cores=2, est_s=60, group="beta")["id"] for i in range(30)]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, flood[0])
        self.now += 10
        early = self.op("lease", owner="a1", cores=2, est_s=60, group="alpha")["id"]   # 先開工的群組後到的單
        self.s.tick()
        self.assertEqual(self.lease(early)["status"], "waiting")
        switched = self.s.leases.reserved_id == early      # 預約頭改圈先開工群組那張
        self.op("lease-release", id=hog)
        self.s.tick()
        early_first = self.lease(early)["status"] == "granted"
        granted_n = sum(1 for i in flood[:4] if self.lease(i)["status"] == "granted")
        self.assertTrue(switched)
        self.assertTrue(early_first)
        self.assertEqual(self.lease(flood[3])["status"], "waiting")   # early(2)+洪流前3張(各2)=8 顆，後面的還在等
        print(f"GROUP_TEST flood30 early_first={int(early_first)} reserved_switched={int(switched)} flood_granted_first4={granted_n}")

    def test_urgent_ignores_group(self):
        self.mk()
        self._seed_group("alpha", "a0")
        self.now += 10
        self._seed_group("beta", "b0")
        self.now += 10
        hog = self.op("lease", owner="hog", cores=8, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        normal = self.op("lease", owner="a1", cores=8, est_s=60, group="alpha")["id"]
        self.s.tick()
        self.assertEqual(self.s.leases.reserved_id, normal)
        self.now += 10
        urg = self.op("lease", owner="b1", cores=8, est_s=60, group="beta", prio="urgent")["id"]
        self.s.tick()
        self.op("lease-release", id=hog)
        self.s.tick()
        urgent_first = self.lease(urg)["status"] == "granted" and self.lease(normal)["status"] == "waiting"
        self.assertTrue(urgent_first)
        print(f"GROUP_TEST urgent urgent_first={int(urgent_first)}")

    def test_no_group_fifo_and_group_before_groupless(self):
        # 有群組（開工早）排在無群組（送出較早）前面
        self.mk()
        self._seed_group("alpha", "a0")                    # alpha 開工 t=1000
        self.now += 10
        hog = self.op("lease", owner="hog", cores=8, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        plain = self.op("lease", owner="plain", cores=8, est_s=60)["id"]       # 無群組 t=1010
        self.now += 10
        grouped = self.op("lease", owner="a1", cores=8, est_s=60, group="alpha")["id"]   # t=1020
        self.s.tick()
        self.op("lease-release", id=hog)
        self.s.tick()
        group_first = self.lease(grouped)["status"] == "granted" and self.lease(plain)["status"] == "waiting"
        self.assertTrue(group_first)
        # 無群組之間照舊 FIFO
        self.mk()
        hog = self.op("lease", owner="hog", cores=8, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        g1 = self.op("lease", owner="g1", cores=8, est_s=60)["id"]
        self.now += 10
        g2 = self.op("lease", owner="g2", cores=8, est_s=60)["id"]
        self.s.tick()
        self.op("lease-release", id=hog)
        self.s.tick()
        fifo = self.lease(g1)["status"] == "granted" and self.lease(g2)["status"] == "waiting"
        self.assertTrue(fifo)
        print(f"GROUP_TEST no_group fifo={int(fifo)} group_first={int(group_first)}")

    def test_restart_keeps_group_start(self):
        self.mk()
        first = self._seed_group("alpha", "a0")            # t=1000 開工
        stored = self.lease(first)["group"] == "alpha"
        row = self.con.execute("SELECT first_seen_at FROM lease_groups WHERE grp='alpha'").fetchone()
        self.assertEqual(row[0], 1000.0)
        self.s = self._sched()                             # 換版重啟：新排隊器實例接同一資料庫
        self.now += 10
        hog = self.op("lease", owner="hog", cores=8, est_s=10000, max_s=10000)["id"]
        self.s.tick()
        self.assertEqual(self.lease(hog)["status"], "granted")
        self.now += 30
        plain = self.op("lease", owner="plain", cores=8, est_s=60)["id"]       # t=1040 無群組
        self.now += 10
        late = self.op("lease", owner="a1", cores=8, est_s=60, group="alpha")["id"]   # t=1050 同群組後到
        self.s.tick()
        self.op("lease-release", id=hog)
        self.s.tick()
        kept = self.lease(late)["status"] == "granted" and self.lease(plain)["status"] == "waiting"
        row = self.con.execute("SELECT first_seen_at FROM lease_groups WHERE grp='alpha'").fetchone()
        self.assertEqual(row[0], 1000.0)                   # 開工時間沒被後到的單改掉
        self.assertTrue(kept and stored)
        print(f"GROUP_TEST restart first_seen_kept={int(kept)} stored={int(stored)}")

    def test_validation(self):
        self.mk()
        for bad in ("bad group!", 123, "x" * 65, "a/b c"):
            with self.assertRaises(ops.OpError):
                self.op("lease", owner="a", cores=1, est_s=5, group=bad)
        ok = self.op("lease", owner="a", cores=1, est_s=5, group=" beta/g_1.2 ")["id"]
        self.assertEqual(self.lease(ok)["group"], "beta/g_1.2")   # 去空白後存
        none = self.op("lease", owner="a", cores=1, est_s=5, group="")["id"]
        self.assertIsNone(self.lease(none)["group"])              # 空字串當無群組
        print("GROUP_TEST validation bad_rejected=1")


if __name__ == "__main__":
    unittest.main()
