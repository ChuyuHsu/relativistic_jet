"""測試單 log 保留：看板卡還沒放行（含送審中）的單，output.log 留到放行或撤回後 24 小時。
卡的狀態用既有資料代替：清單 entries（分支有沒有 approved_sha）、approvals 表（放行／撤回時間）、
branches 表（已合併）、來源的 drops（放棄時間）。查不到狀態時保守保留。
"""
import os
import time
import unittest
from types import SimpleNamespace

from jet.diskquota import DiskGuard
from tests.test_diskquota import cfg as disk_cfg
from tests.test_jetjobs import JobBase

DAY = 86400


class LogKeepTest(JobBase):
    def setUp(self):
        super().setUp()
        self.now = time.time()
        self.runner = self.s.jetjobs
        self.runner._last_log_clean = 0.0

    # ---------- 造資料 ----------
    def make_job(self, name, *, board_id="J1", status="pass", finished_at, log_path=None):
        cur = self.con.execute(
            "INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,started_at,finished_at,log_path,board_id) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (name, "a" * 40, "a" * 40, status, finished_at - 60, finished_at - 30, finished_at,
             log_path or "", board_id))
        jid = cur.lastrowid
        if log_path is None:
            log_path = os.path.join(self.cfg.state_dir, "jetjobs", str(jid), "output.log")
            self.con.execute("UPDATE jetjobs SET log_path=? WHERE id=?", (log_path, jid))
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        with open(log_path, "w") as f:
            f.write("逐房記錄\n")
        t = finished_at
        os.utime(log_path, (t, t))
        return log_path

    def set_entries(self, entries):
        self.s._entries = entries

    def entry(self, branch, approved_sha=None):
        return {"branch": branch, "parent": None, "approved_sha": approved_sha, "retest": 0}

    def add_branch(self, name, state="pending", updated_at=None):
        self.con.execute(
            "INSERT INTO branches(name,head_sha,content_id,state,seen_at,updated_at) VALUES(?,?,?,?,?,?)",
            (name, "b" * 40, "cid-" + name, state, self.now - 30 * DAY,
             self.now if updated_at is None else updated_at))

    def add_approval(self, branch, at=None, revoked_at=None):
        self.con.execute(
            "INSERT INTO approvals(branch,content_id,by,at,revoked_at) VALUES(?,?,?,?,?)",
            (branch, "cid-" + branch, "reviewer",
             self.now - 30 * DAY if at is None else at, revoked_at))

    def clean(self, now=None):
        return self.runner._clean_old_logs(now=self.now if now is None else now)

    # ---------- 未放行：不管多舊都保留 ----------
    def test_unapproved_card_log_kept_even_if_old(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})   # 在清單上、沒放行版本（含送審中）
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertTrue(os.path.isfile(p))

    def test_unknown_card_state_kept(self):
        self.set_entries(None)                                     # 來源還沒拉成功過：不知道就保留
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertTrue(os.path.isfile(p))

    # ---------- 已放行：放行＋24 小時（且單已結束＋24 小時）後才清 ----------
    def test_approved_over_24h_deleted(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 25 * 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertFalse(os.path.exists(p))

    def test_approved_within_24h_kept(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertTrue(os.path.isfile(p))                         # 放行才 1 小時：還要留

    def test_recent_job_kept_even_if_approved_long_ago(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 30 * DAY)
        p = self.make_job("dev/alpha", finished_at=self.now - 3600)
        self.clean()
        self.assertTrue(os.path.isfile(p))                         # 單結束才 1 小時：留到結束後 24 小時

    # ---------- 已撤回：撤回＋24 小時後才清 ----------
    def test_revoked_over_24h_deleted(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        self.add_approval("dev/alpha", at=self.now - 10 * DAY, revoked_at=self.now - 25 * 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertFalse(os.path.exists(p))

    def test_revoked_within_24h_kept(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        self.add_approval("dev/alpha", at=self.now - 10 * DAY, revoked_at=self.now - 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertTrue(os.path.isfile(p))

    # ---------- 不在清單了（合併／放棄） ----------
    def test_merged_over_24h_deleted(self):
        self.set_entries({})                                       # 清單拉成功過、這條分支不在上面
        self.add_branch("dev/alpha", state="merged", updated_at=self.now - 25 * 3600)
        self.add_approval("dev/alpha", at=self.now - 10 * DAY)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertFalse(os.path.exists(p))

    def test_dropped_over_24h_deleted(self):
        self.set_entries({})
        self.s.source = SimpleNamespace(
            drops=[{"branch": "dev/alpha", "dropping_at": self.now - 25 * 3600}])
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertFalse(os.path.exists(p))

    def test_absent_without_any_time_kept_until_24h_after_first_seen(self):
        self.set_entries({})
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.clean()                                               # 第一次看到不在清單：以現在起算
        self.assertTrue(os.path.isfile(p))
        self.clean(now=self.now + 25 * 3600)                       # 第一次看到＋25 小時：可清
        self.assertFalse(os.path.exists(p))

    # ---------- 其他單照舊 ----------
    def test_non_board_job_uses_finish_time(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})   # 非看板單不是卡的單
        old = self.make_job("jetjob/x", board_id=None, finished_at=self.now - 25 * 3600)
        fresh = self.make_job("jetjob/y", board_id=None, finished_at=self.now - 3600)
        self.clean()
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.isfile(fresh))

    def test_running_job_never_deleted(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 30 * DAY)
        p = self.make_job("dev/alpha", status="running", finished_at=self.now - 30 * DAY)
        self.clean()
        self.assertTrue(os.path.isfile(p))

    def test_pure_helper(self):
        from jet.jetjobs import job_log_deletable
        self.assertFalse(job_log_deletable(self.now - 30 * DAY, None, self.now))
        self.assertFalse(job_log_deletable(self.now - 30 * DAY, self.now - 3600, self.now))
        self.assertTrue(job_log_deletable(self.now - 30 * DAY, self.now - 25 * 3600, self.now))
        self.assertFalse(job_log_deletable(self.now - 3600, self.now - 30 * DAY, self.now))

    # ---------- 接到主迴圈與磁碟清理 ----------
    def test_step_cleans_and_snapshot_protects(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        keep = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.s.jetjobs.step()
        self.assertTrue(os.path.isfile(keep))
        snap = list(getattr(self.s.disk, "extra_protected_paths", []) or [])
        self.assertIn(os.path.abspath(keep), [os.path.abspath(p) for p in snap]
                      + [p for p in snap])

    def test_diskguard_extra_protected_paths_kept(self):
        # 未放行卡的 log 目錄就算在磁碟清理的候選裡，也因為額外保護清單而保留
        wt = os.path.join(self.tmp, "guardwt")
        jobdir = os.path.join(wt, "jobdir")
        os.makedirs(jobdir)
        logp = os.path.join(jobdir, "output.log")
        with open(logp, "w") as f:
            f.write("x\n")
        t = self.now - 7200
        os.utime(logp, (t, t))
        os.utime(jobdir, (t, t))
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        self.make_job("dev/alpha", finished_at=self.now - 30 * DAY, log_path=logp)
        snap = self.runner._protected_log_paths(now=self.now)
        self.assertIn(logp, snap)
        g = DiskGuard(disk_cfg(), wt, procs=lambda: [], du=lambda p: 0,
                      free_mb=lambda p: 10 ** 7)
        g.extra_protected_paths = snap
        g.sweep(set())
        self.assertTrue(os.path.isfile(logp))
        g2 = DiskGuard(disk_cfg(), wt, procs=lambda: [], du=lambda p: 0,
                       free_mb=lambda p: 10 ** 7)
        g2.sweep(set())                                            # 沒保護清單：照舊清（wt 候選）
        self.assertFalse(os.path.exists(jobdir))


if __name__ == "__main__":
    unittest.main()
