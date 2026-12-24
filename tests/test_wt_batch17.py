"""一批 17 張單跑完後，worktree 總量不超過設定上限（DiskGuard 的 quota_mb）。

兩條既有清理路徑都驗：
1. 測試單跑完：worktree 上下文離開即刪（測試單的刪除在背景收斂後，目錄應清空）。
2. 沒離開的殘留（模擬程序被殺）：磁碟水位清理在超過 min_age 後把 wt 殘留下清掉。
每張單在 worktree 裡寫 128KB payload：17 份全留著約 2.2MB，會超過測試設定的 1MB 上限——
所以「總量 <= 上限」這條斷言在清理失效時會紅，不是空過。
"""
import os
import shutil
import tempfile
import time
import unittest

from jet.diskquota import DiskGuard, du_mb
from jet.gitops import GitRepo
from tests.test_diskquota import cfg as disk_cfg
from tests.test_gitops import sh
from tests.test_jetjobs import JobBase

BATCH = 17
PAYLOAD_BYTES = 128 * 1024
QUOTA_MB = 1


class Batch17Test(JobBase):
    """真的跑 17 張工作分支單（每張在自己的 worktree 寫 payload），等全部跑完清完後量總量。"""

    def test_batch17_all_pass_and_worktrees_under_quota(self):
        self.cfg.disk_quota_mb = QUOTA_MB
        self.cfg.disk_floor_free_mb = 0      # 量的是本測試 worktree 用量對額度；不吃跑測試那台機器整顆碟剩多少（開發機根碟常低於預設 10240 MB 保底）
        cmd = ["python3", "-c", "open('payload.bin','wb').write(b'x' * %d)" % PAYLOAD_BYTES]
        for i in range(BATCH):
            self.push_job(f"jetjob/batch{i}", {"cmd": cmd, "cores": 1, "est_s": 10})
        deadline = time.time() + 180
        while time.time() < deadline:
            self.step()
            sts = [r[0] for r in self.con.execute(
                "SELECT status FROM jetjobs WHERE status NOT IN ('queued','running')")]
            if len(sts) >= BATCH:
                break
            time.sleep(0.2)
        sts = [r[0] for r in self.con.execute("SELECT status FROM jetjobs ORDER BY id")]
        self.assertEqual(sts, ["pass"] * BATCH)
        # 跑完的 worktree 在背景刪（測試單收尾把離開動作丟背景）；等收斂後再量
        wt_root = self.repo.wt_root
        deadline = time.time() + 60
        while time.time() < deadline:
            left = [d for d in (os.listdir(wt_root) if os.path.isdir(wt_root) else [])]
            kept = [d for d in left if os.path.isdir(os.path.join(wt_root, d))
                    and not os.path.islink(os.path.join(wt_root, d))]
            if not kept:
                break
            self.step()
            time.sleep(0.2)
        self.assertLessEqual(du_mb(wt_root), QUOTA_MB)


class Leftover17Test(unittest.TestCase):
    """17 張單：15 張正常離開、2 張模擬被殺沒離開；水位清理一輪後總量回到上限內。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="jet_wt17_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.remote = os.path.join(self.tmp, "remote.git")
        sh(self.tmp, "init", "--bare", "-q", "-b", "main", self.remote)
        self.dev = os.path.join(self.tmp, "dev")
        sh(self.tmp, "clone", "-q", self.remote, self.dev)
        sh(self.dev, "checkout", "-q", "-b", "main")
        with open(os.path.join(self.dev, "a.txt"), "w") as f:
            f.write("x\n")
        sh(self.dev, "add", "-A")
        sh(self.dev, "commit", "-q", "-m", "初始")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo = GitRepo(self.remote, os.path.join(self.tmp, "work"))
        self.repo.fetch()
        self.sha = self.repo.main_sha()

    def test_crashed_leftovers_swept_under_quota(self):
        crashed = []
        for i in range(BATCH):
            ctx = self.repo.worktree(self.sha)
            wd = ctx.__enter__()
            with open(os.path.join(wd, "payload.bin"), "wb") as f:
                f.write(b"x" * PAYLOAD_BYTES)
            if i >= BATCH - 2:
                crashed.append(ctx)          # 模擬程序被殺：上下文永遠不離開，目錄留著
            else:
                ctx.__exit__(None, None, None)
        self.assertEqual(len(crashed), 2)
        guard = DiskGuard(
            disk_cfg(disk_quota_mb=QUOTA_MB, disk_measure_paths=[self.repo.wt_root]),
            self.repo.wt_root, clock=lambda: time.time() + 7200,
            procs=lambda: [], free_mb=lambda p: 10 ** 7)
        guard.sweep(set())
        self.assertLessEqual(du_mb(self.repo.wt_root), QUOTA_MB)
        left = [d for d in (os.listdir(self.repo.wt_root) if os.path.isdir(self.repo.wt_root) else [])
                if os.path.isdir(os.path.join(self.repo.wt_root, d))]
        self.assertEqual(left, [])


if __name__ == "__main__":
    unittest.main()
