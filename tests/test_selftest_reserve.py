"""放行自測保留核重播：有放行卡等自測時，連續來的普通租約（看板單／小單）不能把核全拿走，
自測要在 10 分鐘內開跑；緊急租約與沒放行／沒在等自測時不受保留影響。

重播情境：池 8 顆、自測一張要 2 顆，有一張已放行分支在等自測，外面每分鐘來一張要滿池、跑兩分鐘的
普通租約。以前租約在每輪 tick 的自測派工之前配核，核一空出來就被新租約整批拿走，自測一直等不到。
"""
import unittest

from jet import store
from tests.test_leases import LeaseBase


class SelftestReserveReplayTest(LeaseBase):
    def _selftest_started(self):
        return [j for j in self.s.jobs.values() if j.kind == "selftest" and j.branch == "a"]

    def _approved_pending_a(self):
        self.repo.add("a")
        self.s.tick()
        store.approve(self.con, "a", "t")
        self.assertEqual(store.get_branch(self.con, "a")["state"], "pending")

    def test_selftest_starts_within_10_minutes_under_continuous_normal_leases(self):
        """連續普通租約下，已放行自測 10 分鐘內開跑（重播以前的餓死情境）。"""
        self.mk(lease_heartbeat_s=0)
        self._approved_pending_a()
        t0 = self.now
        granted = []                                    # (租約 id, 拿到核的時間)
        started_after = None
        for rnd in range(40):                           # 每輪前進 60 秒，最多重播 40 分鐘
            for lid, at in list(granted):
                if self.now - at >= 120:                # 這張租約跑完兩分鐘，歸還
                    self.op("lease-release", id=lid)
                    granted.remove((lid, at))
            r = self.op("lease", owner=f"board{rnd}", cores=8, est_s=120, prio="normal")
            self.s.tick()
            if self.lease(r["id"])["status"] == "granted":
                granted.append((r["id"], self.now))
            if self._selftest_started():
                started_after = self.now - t0
                break
            self.now += 60
        self.assertIsNotNone(started_after, "自測 40 分鐘還沒開跑（被連續普通租約餓死）")
        self.assertLessEqual(started_after, 600)        # 10 分鐘內開跑

    def test_urgent_lease_is_not_held_back_by_the_reserve(self):
        """緊急租約優先序高於自測：保留不能擋它，核照樣先給它。"""
        self.mk(lease_heartbeat_s=0)
        self._approved_pending_a()
        u = self.op("lease", owner="fix", cores=8, est_s=120, prio="urgent")["id"]
        self.s.tick()
        self.assertEqual(self.lease(u)["status"], "granted")
        self.assertEqual(self._selftest_started(), [])

    def test_no_reserve_without_an_approved_pending_selftest(self):
        """沒有放行卡在等自測（含還沒放行的）時，普通租約照常拿滿池。"""
        self.mk(lease_heartbeat_s=0)
        n = self.op("lease", owner="n", cores=8, est_s=120, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.lease(n)["status"], "granted")        # 沒分支在等
        self.op("lease-release", id=n)
        self.s.tick()
        self.repo.add("a")                                          # 有分支但沒放行（先審後測）
        self.s.tick()
        n2 = self.op("lease", owner="n2", cores=8, est_s=120, prio="normal")["id"]
        self.s.tick()
        self.assertEqual(self.lease(n2)["status"], "granted")


if __name__ == "__main__":
    unittest.main()
