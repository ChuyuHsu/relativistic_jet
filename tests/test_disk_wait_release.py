"""TOOL-JET-DISK-WAIT-RELEASE：看板單等碟時不拿著租約空等。

兩案都用假看板送真看板單、真骨架 JobBase（真 git／真 Scheduler／真租約），只切 DiskGuard 的
水位數字（usage_mb 對額度）模擬「碟不夠→碟夠了」：額度設 1 MB、保底設 0，usage_mb 高於額度
就是 why_low 有字、低於額度就是沒事，不碰測試機真的磁碟剩餘。
"""
import logging
import time
import unittest

from tests.test_gitops import sh
from tests.test_jetjobs import FakeBoard, JobBase


class DiskWaitBase(JobBase):
    """假看板＋dev/x 分支（照 BoardJobTest 的 setUp，抽出來只給本檔兩案用，不繼承它的 test 方法）。"""

    def setUp(self):
        super().setUp()
        self.cfg.disk_quota_mb = 1
        self.cfg.disk_floor_free_mb = 0
        self.cfg.jobs_url, self.cfg.jobs_poll_s = "http://board", 0
        self.b = FakeBoard()
        self.s.jetjobs.board = self.b
        sh(self.dev, "checkout", "-q", "-b", "dev/x")
        self.write("extra.txt", "x")
        self.commit("開發")
        sh(self.dev, "push", "-q", "origin", "dev/x")
        self.dev_sha = sh(self.dev, "rev-parse", "HEAD")
        sh(self.dev, "checkout", "-q", "main")
        self._disk_low(False)

    def _disk_low(self, low):
        # DiskGuard.why_low 看的是上一輪量到的 usage_mb：>額度(1) 回原因，<=額度回 None。
        self.s.disk.usage_mb = 999 if low else 0

    def _job(self, bid):
        return self.con.execute(
            "SELECT * FROM jetjobs WHERE board_id=? ORDER BY id DESC LIMIT 1", (bid,)).fetchone()

    def _all_leases_of(self, bid):
        # job 已結束時 lease_id 可能還指著最後一張；放掉回排隊時 lease_id 清掉，所以另用 owner 查全部。
        return list(self.con.execute(
            "SELECT * FROM leases WHERE owner=? ORDER BY id", (f"job:{bid}",)))

    def _wait_reports(self, bid, want_status, secs=5):
        t0 = time.time()
        while time.time() - t0 < secs:
            self.s.jetjobs._collect_reports()
            if any(r.get("id") == bid and r.get("status") == want_status for r in self.b.reports):
                return True
            time.sleep(0.05)
        self.s.jetjobs._collect_reports()
        return any(r.get("id") == bid and r.get("status") == want_status for r in self.b.reports)

    def _wait_lines_during(self, fn):
        """跑 fn 期間收 jet logger 的訊息，回 JET_DISK_WAIT 的行（沒有就空清單；不用 assertLogs 是它沒日誌會先紅）。"""
        msgs = []

        class _Collect(logging.Handler):
            def emit(self, record):
                msgs.append(record.getMessage())

        logger = logging.getLogger("jet")
        handler = _Collect(level=logging.INFO)
        old_level = logger.level
        logger.setLevel(logging.INFO)
        logger.addHandler(handler)
        try:
            fn()
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)
        return [m for m in msgs if "JET_DISK_WAIT" in m]

    def _statuses(self, bid):
        return [r.get("status") for r in self.b.reports if r.get("id") == bid]


class DiskWaitReleaseTest(DiskWaitBase):
    def test_no_lease_when_low(self):
        """碟不夠時看板單不建租約（leases 表連一張都沒有）、留 queued 等核流程；碟夠了才建並跑到 pass，無 infra。"""
        self._disk_low(True)
        self.b.jobs.append({"id": "JDW1", "branch": "dev/x",
                            "spec": {"cmd": "python3 run.py", "cores": 1, "est_s": 10}})
        wait_lines = self._wait_lines_during(self.step)
        # accepted 是背景回報：等它落到假看板（不另外加狀態，照舊等核流程的 accepted）
        got_accepted = self._wait_reports("JDW1", "accepted")
        row = self._job("JDW1")
        no_lease_rows = self._all_leases_of("JDW1")
        still_queued = row is not None and row["status"] == "queued" and not row["lease_id"]
        # 連續等碟只印第一次：再 step 一輪（主迴圈只在 jetjobs，不經 leases）不應再印一遍
        wait_lines2 = self._wait_lines_during(self.s.jetjobs.step)
        row = self._job("JDW1")
        still_queued = still_queued and row["status"] == "queued" and not row["lease_id"] \
            and not self._all_leases_of("JDW1")
        self._disk_low(False)                                     # 碟清出來
        got = self.run_until_done()
        sts = self._statuses("JDW1")
        ok = 1 if (len(wait_lines) == 1 and "job=JDW1" in wait_lines[0] and "act=no_lease" in wait_lines[0]
                   and not wait_lines2 and got_accepted and still_queued
                   and got == "pass" and sts[-2:] == ["running", "pass"] and "infra" not in sts
                   and len(self._all_leases_of("JDW1")) == 1) else 0
        print(f"\nDWR_TEST case=no_lease_when_low ok={ok} wait={wait_lines} wait2={wait_lines2} "
              f"statuses={sts} leases={[(r['status'], r['end_reason']) for r in self._all_leases_of('JDW1')]}",
              flush=True)
        self.assertEqual(ok, 1)

    def test_release_on_disk(self):
        """授予之後碟才不夠：租約被放掉（released／disk_wait）、單回 queued 清 lease_id、不算 infra；
        碟清出來後重新建租約照常跑到 pass，全程看板回報不出現 infra。"""
        self._disk_low(False)
        self.b.jobs.append({"id": "JDW2", "branch": "dev/x",
                            "spec": {"cmd": "python3 run.py", "cores": 1, "est_s": 10}})
        self.step()                                               # 收單建租約（waiting），還沒授予
        self.s.leases.step()                                      # 只授予，不經 jetjobs 開跑（確定停在 granted 未啟動）
        lease = self._job("JDW2")
        granted = lease is not None and bool(lease["lease_id"]) and not self.s.jetjobs._starting
        got_accepted = self._wait_reports("JDW2", "accepted")
        rows = self._all_leases_of("JDW2")
        granted = granted and len(rows) == 1 and rows[0]["status"] == "granted"
        self._disk_low(True)                                      # 授予之後碟才不夠
        wait_lines = self._wait_lines_during(self.s.jetjobs.step)  # _maybe_start 看到 granted＋碟不夠：放掉租約
        row = self._job("JDW2")
        rows = self._all_leases_of("JDW2")
        released_ok = (row["status"] == "queued" and not row["lease_id"] and len(rows) == 1
                       and rows[0]["status"] == "released" and rows[0]["end_reason"] == "disk_wait"
                       and "infra" not in self._statuses("JDW2"))
        self._disk_low(False)                                     # 碟清出來
        got = self.run_until_done()
        sts = self._statuses("JDW2")
        all_rows = self._all_leases_of("JDW2")
        ok = 1 if (granted and got_accepted and released_ok
                   and len(wait_lines) == 1 and "job=JDW2" in wait_lines[0]
                   and "act=release" in wait_lines[0]
                   and got == "pass" and sts[-2:] == ["running", "pass"] and "infra" not in sts
                   and len(all_rows) == 2 and all_rows[0]["status"] == "released"
                   and all_rows[0]["end_reason"] == "disk_wait") else 0
        print(f"\nDWR_TEST case=release_on_disk ok={ok} wait={wait_lines} statuses={sts} "
              f"leases={[(r['status'], r['end_reason']) for r in all_rows]}", flush=True)
        self.assertEqual(ok, 1)


if __name__ == "__main__":
    unittest.main()
