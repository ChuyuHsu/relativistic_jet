"""測試單 log 保留：看板卡還沒放行（含送審中）的單，output.log 留到放行或撤回後 24 小時，
之後才離開保護清單（由磁碟清理照舊處理；本卡不新增刪除路徑）。

卡的狀態用既有資料代替：清單 entries（分支有沒有 approved_sha）、approvals 表（放行／撤回時間）、
branches 表（已合併 head 對應）、來源的 drops（放棄時間）。查不到狀態時保守保留。
用 commit 送的單（name 是 commit 雜湊）要能對到所屬分支，找不到所屬分支就一律保留，
絕不因為對不上就起算 24 小時被刪。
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
    def make_job(self, name, *, board_id="J1", status="pass", finished_at, log_path=None, sha=None):
        sha = sha or ("a" * 40)
        cur = self.con.execute(
            "INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,started_at,finished_at,log_path,board_id) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (name, sha, sha, status, finished_at - 60, finished_at - 30, finished_at,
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

    def add_branch(self, name, state="pending", updated_at=None, head_sha=None):
        self.con.execute(
            "INSERT INTO branches(name,head_sha,content_id,state,seen_at,updated_at) VALUES(?,?,?,?,?,?)",
            (name, head_sha or ("b" * 40), "cid-" + name, state, self.now - 30 * DAY,
             self.now if updated_at is None else updated_at))

    def add_approval(self, branch, at=None, revoked_at=None):
        self.con.execute(
            "INSERT INTO approvals(branch,content_id,by,at,revoked_at) VALUES(?,?,?,?,?)",
            (branch, "cid-" + branch, "reviewer",
             self.now - 30 * DAY if at is None else at, revoked_at))

    def protected(self, now=None):
        return self.runner._protected_log_paths(now=self.now if now is None else now)

    # ---------- 未放行：不管多舊都保護 ----------
    def test_unapproved_card_log_protected_even_if_old(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})   # 在清單上、沒放行版本（含送審中）
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected(now=self.now + 30 * DAY))

    def test_unknown_card_state_protected(self):
        self.set_entries(None)                                     # 來源還沒拉成功過：不知道就保留
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected(now=self.now + 30 * DAY))

    # ---------- 已放行：放行＋24 小時（且單已結束＋24 小時）後離開保護清單 ----------
    def test_approved_over_24h_unprotected_but_file_kept(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 25 * 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertNotIn(p, self.protected())
        self.assertTrue(os.path.isfile(p))                         # 本卡不新增刪除：檔案還在，磁碟清理照舊

    def test_approved_within_24h_protected(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected())

    def test_recent_job_protected_even_if_approved_long_ago(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 30 * DAY)
        p = self.make_job("dev/alpha", finished_at=self.now - 3600)
        self.assertIn(p, self.protected())                         # 單結束才 1 小時：留到結束後 24 小時

    # ---------- 已撤回：撤回＋24 小時後才離開保護清單 ----------
    def test_revoked_over_24h_unprotected(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        self.add_approval("dev/alpha", at=self.now - 10 * DAY, revoked_at=self.now - 25 * 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertNotIn(p, self.protected())

    def test_revoked_within_24h_protected(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        self.add_approval("dev/alpha", at=self.now - 10 * DAY, revoked_at=self.now - 3600)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected())

    # ---------- 不在清單了（合併／放棄） ----------
    def test_merged_over_24h_unprotected(self):
        self.set_entries({})                                       # 清單拉成功過、這條分支不在上面
        self.add_branch("dev/alpha", state="merged", updated_at=self.now - 25 * 3600)
        self.add_approval("dev/alpha", at=self.now - 10 * DAY)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertNotIn(p, self.protected())

    def test_dropped_over_24h_unprotected(self):
        self.set_entries({})
        self.s.source = SimpleNamespace(
            drops=[{"branch": "dev/alpha", "dropping_at": self.now - 25 * 3600}])
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertNotIn(p, self.protected())

    # ---------- 不在清單又查不到時間戳：第一次看到起算；回清單要清掉舊起算 ----------
    def test_absent_without_any_time_protected_until_24h_after_first_seen(self):
        self.set_entries({})
        self.add_branch("dev/alpha")                               # jet 看過這條分支，但無任何時間戳
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected())                         # 第一次看到不在清單：以現在起算，還在保護期
        self.assertNotIn(p, self.protected(now=self.now + 25 * 3600))

    def test_absent_record_cleared_when_branch_returns(self):
        self.set_entries({})
        self.add_branch("dev/alpha")
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.protected()                                           # 記下 absent 起算（t0）
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})   # 分支回清單（未放行）
        self.assertIn(p, self.protected())
        row = self.con.execute("SELECT 1 FROM meta WHERE key=?",
                               ("joblog_absent:dev/alpha",)).fetchone()
        self.assertIsNone(row)                                     # 回清單時要清掉舊 absent 記錄
        self.set_entries({})                                       # 再次離開清單
        later = self.now + 25 * 3600                               # 若用舊 t0 起算這時會立刻解除保護
        self.assertIn(p, self.protected(now=later))                # 應以再次離開的時間重新起算：還在保護期

    # ---------- 用 commit 送的單（name 是雜湊）：對得到所屬分支就跟著卡走，對不到一律保留 ----------
    def test_commit_sent_job_follows_its_branch_card(self):
        sha = "d" * 40
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})   # 所屬卡還沒放行（含送審中）
        self.add_branch("dev/alpha", head_sha=sha)                # branches 表用 head 對應到分支
        p = self.make_job(sha, finished_at=self.now - 30 * DAY, sha=sha)
        self.assertIn(p, self.protected(now=self.now + 30 * DAY))  # 卡未放行：不被清、不起算 absent

    def test_orphan_commit_job_always_protected(self):
        sha = "f" * 40
        self.set_entries({})                                       # 無法對應到任何分支／卡
        p = self.make_job(sha, finished_at=self.now - 30 * DAY, sha=sha)
        self.assertIn(p, self.protected(now=self.now + 30 * DAY))  # 查不到就保留，絕不起算 24 小時

    def test_commit_sent_job_after_card_approved_over_24h_unprotected(self):
        sha = "e" * 40
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_branch("dev/alpha", head_sha=sha)
        self.add_approval("dev/alpha", at=self.now - 25 * 3600)
        p = self.make_job(sha, finished_at=self.now - 30 * DAY, sha=sha)
        self.assertNotIn(p, self.protected())                      # 對到已放行超過 24 小時：離開保護清單

    # ---------- 其他單照舊（非看板單以結束時間為準；本卡不刪檔，磁碟清理照舊） ----------
    def test_non_board_job_protection_ends_24h_after_finish(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        old = self.make_job("job/x", board_id=None, finished_at=self.now - 25 * 3600)
        fresh = self.make_job("job/y", board_id=None, finished_at=self.now - 3600)
        prot = self.protected()
        self.assertNotIn(old, prot)                                # 結束超過 24 小時：不再受本卡保護（照舊可清）
        self.assertIn(fresh, prot)
        self.assertTrue(os.path.isfile(old))                       # 但 jetjobs 程式本身不刪它

    def test_running_job_always_protected(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 30 * DAY)
        p = self.make_job("dev/alpha", status="running", finished_at=self.now - 30 * DAY)
        self.assertIn(p, self.protected())

    def test_pure_helper(self):
        from jet.jetjobs import job_log_deletable
        self.assertFalse(job_log_deletable(self.now - 30 * DAY, None, self.now))
        self.assertFalse(job_log_deletable(self.now - 30 * DAY, self.now - 3600, self.now))
        self.assertTrue(job_log_deletable(self.now - 30 * DAY, self.now - 25 * 3600, self.now))
        self.assertFalse(job_log_deletable(self.now - 3600, self.now - 30 * DAY, self.now))

    # ---------- 本卡只做保留／保護，不新增刪除路徑 ----------
    def test_no_new_deletion_path(self):
        self.assertFalse(hasattr(self.runner, "_clean_old_logs"))  # main 原本沒有的刪除路徑不新增
        self.set_entries({"dev/alpha": self.entry("dev/alpha", approved_sha="c" * 40)})
        self.add_approval("dev/alpha", at=self.now - 30 * DAY)
        p = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.runner._clean_logs_step()                             # 只更新保護快照，不刪檔
        self.assertTrue(os.path.isfile(p))

    # ---------- 接到主迴圈與磁碟清理 ----------
    def test_step_snapshot_protects_unapproved_only(self):
        self.set_entries({"dev/alpha": self.entry("dev/alpha")})
        keep = self.make_job("dev/alpha", finished_at=self.now - 30 * DAY)
        self.s.jetjobs.step()
        snap = list(getattr(self.s.disk, "extra_protected_paths", []) or [])
        self.assertIn(os.path.abspath(keep), [os.path.abspath(p) for p in snap] + snap)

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
        snap = self.protected()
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
