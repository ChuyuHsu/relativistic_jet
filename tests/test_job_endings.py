"""測試單（排隊器自己開的工作）的結束情況：開跑前取消不發核、開跑後取消與逾時走收回那套、排隊器換版後接回。"""
import os
import signal
import time
import unittest

from jet import config, cores as jcores, leases
from jet.scheduler import Scheduler
from tests.fakes import FakeExecutor
from tests.test_jetjobs import FakeBoard, JobBase
from tests.test_lease_endings import _pool4


class Board(FakeBoard):
    """多認得 GET /api/jobs/<單號>（看單子現在的狀態）。"""

    def __call__(self, cfg, method, path, body=None, timeout=20):
        if method == "GET" and path.startswith("/api/jobs/"):
            bid = path.rsplit("/", 1)[1]
            return {"id": bid, "status": "cancelled" if bid in self.cancelled else "running"}
        return super().__call__(cfg, method, path, body, timeout)


class JobEndings(JobBase):
    def setUp(self):
        super().setUp()
        pool, _ = _pool4()
        d = {"git": {"remote": self.remote}, "paths": {"state_dir": self.cfg.state_dir, "work_dir": self.cfg.work_dir},
             "cores": {"pool": pool, "selftest_cores": 1, "batch_cores": 1},
             "commands": {"test": ["t"]}, "limits": {"batch_max": 2, "lease_grace_s": 1},
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}},
             "jobs": {"enabled": True, "url": "http://board", "poll_seconds": 0}}
        self.cfg = config.parse(d)
        self.s = self._sched()
        self.b = Board()
        self.s.jetjobs.board = self.b
        self.push_job("dev/x", {"cmd": "true", "cores": 1, "est_s": 5})     # 一條開發分支給測試單用

    def _sched(self):
        s = Scheduler(self.cfg, self.con, self.repo, FakeExecutor(self.repo), clock=time.time,
                      foreign_busy=lambda cores, pgids: set())
        if hasattr(self, "b"):
            s.jetjobs.board = self.b
        return s

    def job(self):
        return self.con.execute("SELECT * FROM jetjobs WHERE board_id IS NOT NULL ORDER BY id DESC LIMIT 1").fetchone()

    def lease_of(self, j):
        return self.con.execute("SELECT * FROM leases WHERE id=?", (j["lease_id"],)).fetchone()

    def until_running(self):
        for _ in range(100):
            self.step()
            j = self.job()
            if j is not None and j["status"] == "running":
                return j
            time.sleep(0.1)
        self.fail("沒開跑")

    def test_job_cancel_before_start(self):
        """還在排隊（核被占滿）時看板取消：拿掉、租約取消，從頭到尾沒拿到核。"""
        hog = self.con.execute("INSERT INTO leases(owner,units,est_s,max_s,prio,status,requested_at) "
                               "VALUES('hog',4,99,99,0,'waiting',0)").lastrowid
        self.step()
        self.b.jobs.append({"id": "J1", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 5}})
        self.step()
        self.assertEqual(self.job()["status"], "queued")
        self.b.cancelled.add("J1")
        self.step()
        j = self.job()
        self.assertEqual(j["status"], "cancelled")
        L = self.lease_of(j)
        self.assertEqual(L["status"], "cancelled")
        self.assertIsNone(L["granted_at"])
        leases.release(self.con, time.time(), {"id": hog})

    def test_job_cancel_running(self):
        """開跑後看板取消：停掉群組、群組空了放核，狀態記取消。"""
        self.b.jobs.append({"id": "J2", "branch": "dev/x", "spec": {"cmd": ["sleep", "60"], "cores": 1, "est_s": 60}})
        j = self.until_running()
        pg = j["pgid"]
        self.b.cancelled.add("J2")
        for _ in range(100):
            self.step()
            if self.job()["status"] != "running":
                break
            time.sleep(0.1)
        self.assertEqual(self.job()["status"], "cancelled")
        self.assertFalse(jcores.group_members(pg))
        self.step()
        self.assertFalse(self.s.pool.busy)
        self.assertNotIn(self.lease_of(j)["status"], ("waiting", "granted"))

    def test_job_timeout_releases(self):
        """超過 max_s：收回停群組，狀態 timeout，群組空了核就回來。"""
        self.b.jobs.append({"id": "J3", "branch": "dev/x", "spec": {"cmd": ["sleep", "60"], "cores": 1, "est_s": 1, "max_s": 1}})
        j = self.until_running()
        for _ in range(100):
            self.step()
            if self.job()["status"] != "running":
                break
            time.sleep(0.1)
        self.assertEqual(self.job()["status"], "timeout")
        self.assertFalse(jcores.group_members(j["pgid"]))
        self.step()
        self.assertFalse(self.s.pool.busy)
        self.assertEqual(self.lease_of(j)["status"], "expired")

    def test_restart_readopts_job(self):
        """排隊器換版、測試單還在跑：行程號與啟動時間對得上就接回，跑完照讀結束碼回報，核不重複出租。"""
        self.b.jobs.append({"id": "J4", "branch": "dev/x", "spec": {"cmd": "sleep 2; exit 4", "cores": 1, "est_s": 30}})
        j = self.until_running()
        old = self.s.jetjobs.procs[j["id"]]
        self.s = self._sched()                                         # 換版：新的排隊器不認得舊的子行程物件
        self.step()
        self.assertEqual(self.job()["status"], "running")
        self.assertTrue(set(int(x) for x in j["cores"].split(",")) <= self.s.pool.busy)
        for _ in range(100):
            old.poll()                                                 # 測試行程是真正的親，替它收殭屍
            self.step()
            if self.job()["status"] != "running":
                break
            time.sleep(0.1)
        j2 = self.job()
        self.assertEqual(j2["status"], "fail")
        self.assertEqual(j2["exit_code"], 4)
        self.assertEqual(self.b.reports[-1]["status"], "fail")
        self.step()
        self.assertFalse(self.s.pool.busy)

    def test_restart_job_gone_marked_infra(self):
        """換版時行程對不上（已經不在）：記中斷、放核，看板的單自己重排一次。"""
        self.b.jobs.append({"id": "J5", "branch": "dev/x", "spec": {"cmd": ["sleep", "60"], "cores": 1, "est_s": 30}})
        j = self.until_running()
        old = self.s.jetjobs.procs[j["id"]]
        os.killpg(j["pgid"], signal.SIGKILL)
        old.wait()
        self.s = self._sched()
        self.step()
        self.assertEqual(self.con.execute("SELECT status FROM jetjobs WHERE id=?", (j["id"],)).fetchone()[0], "interrupted")
        self.assertNotIn(self.lease_of(j)["status"], ("waiting", "granted"))


if __name__ == "__main__":
    unittest.main()
