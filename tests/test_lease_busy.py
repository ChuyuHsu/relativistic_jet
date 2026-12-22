"""主行程忙（大批看板單同時進來）時租核不能壞：202 回應用憑證查回租約、一輪開單有上限、看板回報不擋主迴圈、慢的一輪留 log。"""
import json
import os
import tempfile
import time
import unittest
from unittest import mock

from jet import api, config, db, jetjobs, leases, ops, serve
from jet.scheduler import Scheduler
from tests._pool import pool_cores
from tests.fakes import FakeExecutor, FakeRepo
from tests import test_jetjobs as tj


class TokenTest(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.con = db.connect(os.path.join(t.name, "a.sqlite"))
        self.addCleanup(self.con.close)

    def req(self, **kw):
        a = {"owner": "t", "cores": 1, "est_s": 5}
        a.update(kw)
        return ops.apply(self.con, "lease", a, "t", 1000.0)

    def test_token_lookup_and_idempotent(self):
        r1 = self.req(token="abcd1234efgh")
        r2 = self.req(token="abcd1234efgh")           # 同一憑證重送不多建
        self.assertEqual(r1["id"], r2["id"])
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM leases").fetchone()[0], 1)
        self.assertEqual(leases.query_token(self.con, "abcd1234efgh")["id"], r1["id"])
        with self.assertRaises(leases.LeaseError) as e:
            leases.query_token(self.con, "nope00000000")
        self.assertEqual(e.exception.code, 404)

    def test_no_token_still_works_and_bad_token_rejected(self):
        a, b = self.req(), self.req()
        self.assertNotEqual(a["id"], b["id"])
        with self.assertRaises(ops.OpError):
            self.req(token="壞 憑證")


class CliBusyTest(unittest.TestCase):
    """主行程 10 秒內沒處理完寫入、API 回 202 沒有 id：jet lease run 要用憑證等到租約，照常跑完、歸還，不留殘留。"""

    def test_lease_run_survives_202(self):
        from jet import cli
        from jet.client import Client
        from tests.ops_helpers import Running, make_env
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = make_env(tmp.name)
        cfgd = env["cfg"]
        cfgd["cores"] = {"pool": pool_cores(4)}
        with open(env["config"], "w", encoding="utf-8") as f:
            json.dump(cfgd, f)
        os.makedirs(env["state"], exist_ok=True)

        def factory(cfg, con, wq):
            repo = FakeRepo()
            return Scheduler(cfg, con, repo, FakeExecutor(repo), foreign_busy=lambda cores, pgids: set())

        out = os.path.join(tmp.name, "ran.txt")
        with mock.patch.object(api, "WRITE_WAIT_S", 0.0), Running(env, factory) as r:
            rc = cli.main(["lease", "run", "--url", r.url, "--write-key-file", env["wk"], "--owner", "t",
                           "--cores", "1", "--est", "5", "--", "python3", "-c",
                           f"import os;open({out!r},'w').write(os.environ['JET_LEASE_ID'])"])
            self.assertEqual(rc, 0)
            lid = int(open(out).read())                               # 指令真的跑了，拿到的是那張租約
            c = Client(r.url, write_key=env["write_key"])
            for _ in range(50):                                        # 歸還也是排進佇列（202），等主行程處理
                rows = c.get("/leases?all=1")
                if rows and rows[0]["status"] != "granted":
                    break
                time.sleep(0.1)
            self.assertEqual(len(rows), 1)                            # 沒有多出沒人管的租約
            self.assertEqual(rows[0]["id"], lid)
            self.assertEqual(rows[0]["status"], "released")


class BatchStartTest(tj.JobBase):
    def setUp(self):
        super().setUp()
        self.cfg.jobs_url, self.cfg.jobs_poll_s = "http://board", 0
        self.b = tj.FakeBoard()
        self.s.jetjobs.board = self.b
        tj.sh(self.dev, "checkout", "-q", "-b", "dev/x")
        self.write("extra.txt", "x")
        self.commit("開發")
        tj.sh(self.dev, "push", "-q", "origin", "dev/x")
        tj.sh(self.dev, "checkout", "-q", "main")

    def test_slow_checkout_does_not_block_step(self):
        """建 worktree 丟背景：一張檢出 1 秒、同時 4 張（池子 4 核），主迴圈每輪仍不等檢出，4 張幾乎同時開跑。"""
        real = self.repo.worktree

        def slow(sha):
            time.sleep(1.0)
            return real(sha)
        self.repo.worktree = slow
        for i in range(4):
            self.b.jobs.append({"id": f"C{i}", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 60}})
        self.addCleanup(self.s.jetjobs.shutdown)
        longest, t_end = 0.0, time.time() + 10
        while time.time() < t_end:
            t0 = time.time()
            self.repo.fetch()
            self.s.leases.step()
            self.s.jetjobs.step()
            longest = max(longest, time.time() - t0)
            if self.con.execute("SELECT COUNT(*) FROM jetjobs WHERE status='running'").fetchone()[0] == 4:
                break
            time.sleep(0.05)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM jetjobs WHERE status='running'").fetchone()[0], 4)
        self.assertLess(longest, 0.8)                      # 主迴圈沒在等 1 秒的檢出
        self.assertLess(time.time() - (t_end - 10), 4.0)   # 4 張平行檢出，不是 4 秒排隊

    def test_scan_caps_new_jobs_and_fetches_branch_once(self):
        for i in range(6):
            self.b.jobs.append({"id": f"F{i}", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.addCleanup(self.s.jetjobs.shutdown)
        calls = []
        real = self.repo._git

        def spy(*a, **kw):
            if a and a[0] == "fetch":
                calls.append(a)
            return real(*a, **kw)
        self.repo._git = spy
        self.s.jetjobs._scan_board()
        n = self.con.execute("SELECT COUNT(*) FROM jetjobs").fetchone()[0]
        self.assertEqual(n, jetjobs.MAX_NEW_PER_SCAN)                       # 一次最多收 4 張
        self.assertEqual(len(calls), 1)                                      # 同分支只 fetch 一次
        self.assertEqual(self.s.jetjobs._last_poll, 0.0)                     # 還有沒收的：下一輪馬上再領
        self.s.jetjobs._scan_board()
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM jetjobs").fetchone()[0], 6)

    def test_running_report_does_not_block(self):
        slow = self.b

        def board(cfg, method, path, body=None, timeout=20):
            if method == "POST" and body and body.get("status") == "running":
                time.sleep(2)
            return slow(cfg, method, path, body, timeout)
        self.s.jetjobs.board = board
        self.b.jobs.append({"id": "S1", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        worst = 0.0
        t_end = time.time() + 30
        while time.time() < t_end:
            t0 = time.time()
            self.step()
            worst = max(worst, time.time() - t0)
            st = self.con.execute("SELECT status FROM jetjobs").fetchone()
            if st and st[0] not in ("queued", "running"):
                break
            time.sleep(0.1)
        self.assertEqual(st[0], "pass")
        self.assertLess(worst, 1.5)                                    # 慢的看板回報（2 秒）不在主迴圈裡等
        self.assertEqual([r["status"] for r in self.b.reports], ["accepted", "running", "pass"])   # 順序：收單 accepted→開跑 running→結束 pass


class SlowStepLogTest(unittest.TestCase):
    def test_slow_step_logged(self):
        srv = serve.Server.__new__(serve.Server)
        srv.wq = ops.WriteQueue()
        srv.scheduler = None
        srv._step = lambda: None
        clock = iter([0.0, serve.SLOW_STEP_S + 3])
        with mock.patch.object(serve.time, "monotonic", lambda: next(clock)), \
                self.assertLogs("jet", level="WARNING") as cm:
            srv.step()
        self.assertIn("主迴圈這一輪花了", cm.output[0])


if __name__ == "__main__":
    unittest.main()
