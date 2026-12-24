"""TOOL-JET-DISK-WAIT-RELEASE：碟超額時看板／工作分支單不准拿著租約空等到 deadline 變 infra。

1. 碟不夠時單不建租約，碟夠了才建，跑到 pass。
2. 租約授予之後碟才不夠：租約放掉（end_reason=disk_wait）、單回 queued 清掉 lease_id；碟清出來後照常跑到 pass，全程不出現 infra。
"""
import time

from tests.test_jetjobs import JobBase


class FakeDisk:
    enabled = True

    def __init__(self):
        self.low = None

    def why_low(self, state_dir):
        return self.low


class DiskWaitReleaseTest(JobBase):
    def setUp(self):
        super().setUp()
        self.disk = FakeDisk()
        self.s.disk = self.disk

    def job(self):
        return self.con.execute("SELECT * FROM jetjobs ORDER BY id DESC LIMIT 1").fetchone()

    def statuses(self):
        return [r[0] for r in self.con.execute("SELECT status FROM jetjobs")]

    def test_no_lease_when_low(self):
        ok = 0
        try:
            self.disk.low = "quota"
            self.push_job("jetjob/dw1", {"cmd": ["python3", "run.py"], "cores": 1, "est_s": 1})
            self.step(5)
            r = self.job()
            self.assertEqual(r["status"], "queued")
            self.assertIsNone(r["lease_id"])
            self.assertEqual(self.con.execute("SELECT count(*) FROM leases").fetchone()[0], 0)
            time.sleep(2.5)                          # 超過 max_s（est_s×2=2 秒）：沒租約就不會到期變 infra
            self.step(3)
            self.assertEqual(self.job()["status"], "queued")
            self.disk.low = None
            st = self.run_until_done(30)
            self.assertEqual(st, "pass")
            self.assertIsNotNone(self.job()["lease_id"])
            self.assertNotIn("infra", self.statuses())
            ok = 1
        finally:
            print(f"DWR_TEST case=no_lease_when_low ok={ok}", flush=True)

    def test_release_on_disk(self):
        ok = 0
        try:
            self.push_job("jetjob/dw2", {"cmd": ["python3", "run.py"], "cores": 1, "est_s": 1})
            self.repo.fetch()
            self.s.leases.step()
            self.s.jetjobs._scan()                  # 碟夠：建了租約
            r = self.job()
            lid = r["lease_id"]
            self.assertIsNotNone(lid)
            for _ in range(20):                      # 等授予
                self.s.leases.step()
                if self.con.execute("SELECT status FROM leases WHERE id=?", (lid,)).fetchone()[0] == "granted":
                    break
                time.sleep(0.05)
            self.assertEqual(self.con.execute("SELECT status FROM leases WHERE id=?", (lid,)).fetchone()[0], "granted")
            self.disk.low = "quota"                  # 授予之後碟才不夠
            self.step()
            lease = self.con.execute("SELECT status, end_reason FROM leases WHERE id=?", (lid,)).fetchone()
            self.assertEqual((lease[0], lease[1]), ("released", "disk_wait"))
            r = self.job()
            self.assertEqual(r["status"], "queued")
            self.assertIsNone(r["lease_id"])
            time.sleep(2.5)                          # 舊租約的 deadline 早過了：也不准判 infra
            self.step(3)
            self.assertEqual(self.job()["status"], "queued")
            self.disk.low = None
            st = self.run_until_done(30)
            self.assertEqual(st, "pass")
            self.assertNotIn("infra", self.statuses())
            ok = 1
        finally:
            print(f"DWR_TEST case=release_on_disk ok={ok}", flush=True)
