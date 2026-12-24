"""測試工作分支 jetjob/*：輪詢、租核跑、結果寫回結果分支、刪工作分支、逾時、設定錯、推新提交取消舊的。"""
import json
import os
import shutil
import tempfile
import time
import unittest
import urllib.error
import urllib.parse

from jet import config, db, leases
from jet.gitops import GitRepo
from jet.jetjobs import JobRunner, _leased_seconds
from jet.scheduler import Scheduler
from tests._pool import pool_cores
from tests.fakes import FakeExecutor
from tests.test_gitops import sh


class JobBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="jet_jj_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.remote = os.path.join(self.tmp, "remote.git")
        sh(self.tmp, "init", "--bare", "-q", "-b", "main", self.remote)
        self.dev = os.path.join(self.tmp, "dev")
        sh(self.tmp, "clone", "-q", self.remote, self.dev)
        sh(self.dev, "checkout", "-q", "-b", "main")
        self.write("run.py", "import os,sys\nprint('hello')\nprint('RESULT ok cores=' + os.environ['JET_NCORES'])\n"
                             "open('out.json','w').write('{\"v\": 1}')\nsys.exit(int(os.environ.get('RC','0')))\n")
        self.commit("初始")
        sh(self.dev, "push", "-q", "origin", "main")
        d = {"git": {"remote": self.remote}, "paths": {"state_dir": os.path.join(self.tmp, "st"),
                                                         "work_dir": os.path.join(self.tmp, "work")},
             "cores": {"pool": pool_cores(4), "selftest_cores": 1, "batch_cores": 1},
             "commands": {"test": ["t"]}, "limits": {"batch_max": 2, "lease_grace_s": 1},
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}, "jobs": {"enabled": True}}
        self.cfg = config.parse(d)
        os.makedirs(self.cfg.state_dir, exist_ok=True)
        self.con = db.connect(os.path.join(self.tmp, "a.sqlite"))
        self.addCleanup(self.con.close)
        self.repo = GitRepo(self.remote, self.cfg.work_dir)
        self.s = Scheduler(self.cfg, self.con, self.repo, FakeExecutor(self.repo), clock=time.time,
                           foreign_busy=lambda cores, pgids: set())

    def write(self, name, text):
        with open(os.path.join(self.dev, name), "w") as f:
            f.write(text)

    def commit(self, msg):
        sh(self.dev, "add", "-A")
        sh(self.dev, "commit", "-q", "-m", msg)

    def push_job(self, name, spec, base="main"):
        sh(self.dev, "checkout", "-q", base)
        sh(self.dev, "checkout", "-q", "-B", name)
        self.write("job.json", json.dumps(spec))
        self.commit("job")
        sh(self.dev, "push", "-q", "-f", "origin", name)
        sh(self.dev, "checkout", "-q", base)
        return sh(self.dev, "rev-parse", name)

    def step(self, n=1):
        for _ in range(n):
            self.repo.fetch()
            self.s.leases.step()
            self.s.jetjobs.step()

    def run_until_done(self, secs=30):
        t0 = time.time()
        while time.time() - t0 < secs:
            self.step()
            r = self.con.execute("SELECT status FROM jetjobs ORDER BY id DESC LIMIT 1").fetchone()
            if r and r[0] not in ("queued", "running"):
                return r[0]
            time.sleep(0.2)
        self.fail("工作沒跑完")

    def result(self, name, sha):
        sh(self.dev, "fetch", "-q", "origin", "ci/results")
        return json.loads(sh(self.dev, "show", f"origin/ci/results:jetjob/{name}/{sha[:12]}/result.json"))

    def remote_has(self, name):
        return bool(sh(self.tmp, "--git-dir", self.remote, "branch", "--list", name))


class JobTest(JobBase):
    def test_pass_writes_results_and_deletes_branch(self):
        sha = self.push_job("jetjob/a", {"cmd": ["python3", "run.py"], "cores": 2, "est_s": 10,
                                         "artifacts": ["out.json"]})
        self.assertEqual(self.run_until_done(), "pass")
        res = self.result("jetjob/a", sha)
        self.assertEqual((res["status"], res["exit_code"]), ("pass", 0))
        self.assertEqual(res["captured"], ["RESULT ok cores=2"])
        self.assertIn("hello", res["tail"])
        self.assertEqual(res["artifacts"], ["artifacts/out.json"])
        art = sh(self.dev, "show", f"origin/ci/results:jetjob/jetjob/a/{sha[:12]}/artifacts/out.json")
        self.assertEqual(json.loads(art), {"v": 1})
        latest = json.loads(sh(self.dev, "show", "origin/ci/results:jetjob/jetjob/a/latest.json"))
        self.assertEqual(latest["sha"], sha)
        self.assertFalse(self.remote_has("jetjob/a"))
        self.step()
        self.assertFalse(self.s.pool.busy)                       # 核還回去了

    def test_fail_and_string_cmd_and_env(self):
        sha = self.push_job("jetjob/b", {"cmd": "python3 run.py", "cores": 1, "est_s": 10, "env": {"RC": "3"}})
        self.assertEqual(self.run_until_done(), "fail")
        self.assertEqual(self.result("jetjob/b", sha)["exit_code"], 3)

    def test_timeout(self):
        sha = self.push_job("jetjob/c", {"cmd": ["sleep", "60"], "cores": 1, "est_s": 1, "max_s": 1})
        self.assertEqual(self.run_until_done(20), "timeout")
        self.assertEqual(self.result("jetjob/c", sha)["status"], "timeout")

    def test_invalid_spec(self):
        sha = self.push_job("jetjob/d", {"cores": 1, "est_s": 10})
        self.assertEqual(self.run_until_done(), "invalid")
        self.assertIn("cmd", self.result("jetjob/d", sha)["reason"])

    def test_two_results_accumulate(self):
        s1 = self.push_job("jetjob/e1", {"cmd": "true", "cores": 1, "est_s": 5})
        s2 = self.push_job("jetjob/e2", {"cmd": "true", "cores": 1, "est_s": 5})
        for _ in range(100):
            self.step()
            if not self.con.execute("SELECT 1 FROM jetjobs WHERE status IN ('queued','running')").fetchone():
                break
            time.sleep(0.2)
        self.assertEqual(self.result("jetjob/e1", s1)["status"], "pass")
        self.assertEqual(self.result("jetjob/e2", s2)["status"], "pass")

    def test_new_push_supersedes_queued(self):
        hog = self.con.execute("INSERT INTO leases(owner,units,est_s,max_s,prio,status,requested_at) "
                               "VALUES('hog',4,99,99,0,'waiting',0)").lastrowid
        self.step()                                               # hog 佔滿 4 顆
        self.push_job("jetjob/f", {"cmd": "true", "cores": 1, "est_s": 5})
        self.step()
        s2 = self.push_job("jetjob/f", {"cmd": "echo RESULT second", "cores": 1, "est_s": 5})
        self.step()
        st = [r[0] for r in self.con.execute("SELECT status FROM jetjobs ORDER BY id")]
        self.assertEqual(st, ["superseded", "queued"])
        leases.release(self.con, time.time(), {"id": hog})
        self.assertEqual(self.run_until_done(), "pass")
        self.assertEqual(self.result("jetjob/f", s2)["captured"], ["RESULT second"])


if __name__ == "__main__":
    unittest.main()


class FakeBoard:
    """假看板：照真看板行為用 board_status 記每單的看板側狀態（queued 起，回報 accepted／running／結束才往前）；
    領單：平常只回 queued 前 50，帶 include_accepted=1 時 queued 前 50＋accepted 前 50 照送單順序合併。"""

    def __init__(self):
        self.jobs, self.reports, self.fail = [], [], False
        self.cancelled = set()
        self.board_status = {}
        self.gets = []
        self.cancel_at = {}                      # 看板上被取消的單 → 取消時間（秒）
        self.reject_accepted = False             # 模擬舊版看板：accepted 回報回 400

    def _status(self, bid):
        # cancelled 集合只模擬「看板回應回 cancelled」（使用者在領單後、回報前取消），不直接改領單清單，行為同舊假看板
        return self.board_status.get(bid, "queued")

    def __call__(self, cfg, method, path, body=None, timeout=20):
        if self.fail:
            raise OSError("連不上")
        clean, _, query = path.partition("?")
        params = dict(p.split("=", 1) if "=" in p else (p, "") for p in query.split("&") if p)
        if method == "GET" and clean == "/api/queue/jobs":
            self.gets.append(path)
            picked = [j for j in self.jobs if self._status(j["id"]) == "queued"][:50]
            out = {}
            if params.get("include_accepted") == "1":   # accepted 照送單順序翻頁（游標＝上一頁最後一張在 self.jobs 的位置）
                acc = [(i, j) for i, j in enumerate(self.jobs) if self._status(j["id"]) == "accepted"]
                after = int(urllib.parse.unquote(params["accepted_after"])) if params.get("accepted_after") else -1
                page = [(i, j) for i, j in acc if i > after][:50]
                picked += [j for _, j in page]
                out["next_accepted_after"] = str(page[-1][0]) if len(page) == 50 else None
            if "cancelled_since" in params:             # 領單順便帶回窗內取消的單（看板取消時間記在 cancel_at）
                since = int(params["cancelled_since"])
                out["cancelled"] = [b for b, t in self.cancel_at.items() if t >= since]
                out["now"] = int(time.time())
            picked_ids = {j["id"] for j in picked}
            out["jobs"] = [{**j, "status": self._status(j["id"])} for j in self.jobs if j["id"] in picked_ids]
            return out
        if method == "POST" and clean == "/hooks/jobs":
            if self.reject_accepted and body.get("status") == "accepted":
                raise urllib.error.HTTPError("/hooks/jobs", 400, "status 不對", None, None)
            self.reports.append(body)
            bid = body["id"]
            if bid in self.cancelled:
                self.board_status[bid] = "cancelled"
                return {"ok": True, "status": "cancelled"}
            cur = self.board_status.get(bid, "queued")
            st = body.get("status")
            if st == "accepted" and cur == "queued":
                self.board_status[bid] = "accepted"
            elif st == "running" and cur in ("queued", "accepted", "running"):
                self.board_status[bid] = "running"
            elif st in ("pass", "fail", "timeout", "invalid", "infra", "cancelled"):
                self.board_status[bid] = st
            return {"ok": True}
        raise AssertionError(path)


class BoardJobTest(JobBase):
    def setUp(self):
        super().setUp()
        self.cfg.jobs_url, self.cfg.jobs_poll_s = "http://board", 0
        self.b = FakeBoard()
        self.s.jetjobs.board = self.b
        sh(self.dev, "checkout", "-q", "-b", "dev/x")
        self.write("extra.txt", "x")
        self.commit("開發")
        sh(self.dev, "push", "-q", "origin", "dev/x")
        self.dev_sha = sh(self.dev, "rev-parse", "HEAD")
        sh(self.dev, "checkout", "-q", "main")

    def test_board_job_runs_on_dev_branch_and_reports(self):
        self.b.jobs.append({"id": "J1", "branch": "dev/x", "spec": {"cmd": "python3 run.py && ls extra.txt", "cores": 1,
                                                                   "est_s": 10, "artifacts": ["out.json"]}})
        self.assertEqual(self.run_until_done(), "pass")
        st = [r["status"] for r in self.b.reports]
        self.assertEqual(st, ["accepted", "running", "pass"])   # 收進本地佇列先回 accepted，開跑回 running，跑完回結束
        fin = self.b.reports[-1]
        self.assertEqual(fin["ran_sha"], self.dev_sha)
        self.assertEqual(fin["result"]["captured"], ["RESULT ok cores=1"])
        self.assertEqual(json.loads(fin["result"]["artifacts"]["out.json"]["text"]), {"v": 1})
        self.assertTrue(self.remote_has("dev/x"))                   # 開發分支絕不刪
        self.assertFalse(self.remote_has("ci/results"))              # 看板模式不寫 git

    def test_leased_seconds_pass_and_no_lease_infra(self):
        """TOOL-QUOTA-NO-LEASE-FREE：跑完回報實際拿到核的秒數（>0）；等核逾時一次都沒拿到核判 infra 時帶 0。"""
        self.assertEqual(_leased_seconds(None, None, 100.0), 0)
        self.assertEqual(_leased_seconds(100.0, None, 160.0), 60.0)
        self.assertEqual(_leased_seconds(100.0, 130.0, 999.0), 30.0)
        self.b.jobs.append({"id": "QL1", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.assertEqual(self.run_until_done(), "pass")
        fin = self.b.reports[-1]
        self.assertGreater(fin["result"]["leased_seconds"], 0)
        self.b.jobs.append({"id": "QL0", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 60}})
        self.s.jetjobs._scan_board()
        row = self.con.execute("SELECT * FROM jetjobs WHERE board_id='QL0'").fetchone()
        self.assertIsNotNone(row)
        leases._end(self.con, row["lease_id"], "expired", time.time(), "等核逾時")   # 從沒授予過（granted_at 是空的）
        for _ in range(30):
            self.step()
            st = self.con.execute("SELECT status FROM jetjobs WHERE board_id='QL0'").fetchone()
            if st and st[0] == "infra":
                break
            time.sleep(0.05)
        self.assertEqual(st[0], "infra")
        fin0 = [r for r in self.b.reports if r.get("id") == "QL0" and r.get("status") == "infra"][-1]
        print(f"\nQUOTA_LEASE_TEST pass_leased={fin['result']['leased_seconds']} no_lease={fin0['result']['leased_seconds']}", flush=True)
        self.assertEqual(fin0["result"]["leased_seconds"], 0)
        self.assertIsNone(fin0["result"]["seconds"])

    def test_unknown_branch_invalid(self):
        self.b.jobs.append({"id": "J2", "branch": "dev/nope", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.assertEqual(self.run_until_done(), "invalid")
        self.assertEqual(self.b.reports[-1]["status"], "invalid")

    def test_report_retried_when_board_down(self):
        self.b.jobs.append({"id": "J3", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.step()
        self.b.fail = True
        for _ in range(50):
            self.step()
            if self.con.execute("SELECT status FROM jetjobs").fetchone()[0] == "pass":
                break
            time.sleep(0.1)
        self.assertIsNotNone(self.con.execute("SELECT report FROM jetjobs").fetchone()[0])
        self.b.fail = False
        self.step()
        self.assertEqual(self.b.reports[-1]["status"], "pass")
        self.assertIsNone(self.con.execute("SELECT report FROM jetjobs").fetchone()[0])

    def test_cancelled_before_start(self):
        self.b.cancelled.add("J4")
        self.b.jobs.append({"id": "J4", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 5}})
        self.assertEqual(self.run_until_done(), "cancelled")

    def test_job_window_taken(self):
        """看板領單窗：120 張單先掃進本地（只掃不跑，租約不授予＝本地核全滿），再送的新單兩輪內進本地佇列。
        改前版（jetjobs.py＋看板都回舊版）：掃進本地的單在看板仍是 queued 佔著前 50 格，新單掃不到，ok=0。"""
        for i in range(120):
            self.b.jobs.append({"id": f"W{i}", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})

        def local_ids():
            return {r[0] for r in self.con.execute("SELECT board_id FROM jetjobs WHERE board_id IS NOT NULL")}

        for _ in range(40):
            self.s.jetjobs._scan_board()
            self.s.jetjobs._collect_reports()
            if len(local_ids()) >= 120:
                break
            time.sleep(0.02)
        preloaded = len(local_ids())             # 新版 120；改前版只看得到前 50 張（其餘照樣在看板排，不影響量測）
        # 等 accepted 回報都送到假看板；改前版不會回 accepted，等到時間到就直接量測（結果 ok=0）
        t_end = time.time() + 5
        while time.time() < t_end:
            self.s.jetjobs._collect_reports()
            if all(self.b.board_status.get(f"W{i}") == "accepted" for i in range(120)):
                break
            time.sleep(0.05)
        self.b.jobs.append({"id": "Wnew", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        rounds, ok = 0, 0
        for rounds in range(1, 4):
            self.s.jetjobs._scan_board()
            self.s.jetjobs._collect_reports()
            if "Wnew" in local_ids():
                ok = 1
                break
        print(f"\nJOB_WINDOW_TAKEN rounds={rounds} ok={ok}", flush=True)
        self.assertEqual(preloaded, 120)
        self.assertEqual(ok, 1)
        self.assertLessEqual(rounds, 2)

    def test_job_window_recover(self):
        """排隊器重啟且本地資料庫清空：看板 accepted 的單第一輪掃單就全部重收（include_accepted），不丟單。"""
        for bid in ("R1", "R2", "R3"):
            self.b.jobs.append({"id": bid, "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
            self.b.board_status[bid] = "accepted"
        self.b.jobs.append({"id": "R4", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.con.execute("DELETE FROM jetjobs")
        self.con.execute("DELETE FROM leases")
        runner = JobRunner(self.s)                    # 假裝排隊器重啟：新的 runner，第一輪掃單帶 include_accepted
        runner.board = self.b
        runner._scan_board()
        local = {r[0] for r in self.con.execute("SELECT board_id FROM jetjobs WHERE board_id IS NOT NULL")}
        n = sum(1 for bid in ("R1", "R2", "R3") if bid in local)
        lost = 3 - n
        print(f"\nJOB_WINDOW_RECOVER n={n} lost={lost}", flush=True)
        self.assertEqual(lost, 0)

    def test_job_window_cancel(self):
        """accepted 在送出前被取消：看板回 cancelled，本地列直接結束、從沒開跑過。"""
        self.b.cancelled.add("CX1")
        self.b.jobs.append({"id": "CX1", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 60}})
        self.s.jetjobs._scan_board()
        row = None
        for _ in range(60):
            self.s.jetjobs._collect_reports()
            row = self.con.execute("SELECT status, started_at FROM jetjobs WHERE board_id='CX1'").fetchone()
            if row and row[0] == "cancelled":
                break
            time.sleep(0.05)
        ok = 1 if (row and row[0] == "cancelled" and row[1] is None
                   and any(r.get("status") == "accepted" for r in self.b.reports)) else 0
        print(f"\nJOB_WINDOW_CANCEL ok={ok}", flush=True)
        self.assertEqual(ok, 1)

    def test_job_window_recover_many(self):
        """重啟且本地資料庫清空、看板 accepted 超過一頁（120 張）：第一輪掃單翻完所有頁全部重收，不受每輪 4 張上限；
        重收的不再回報 accepted；之後的領單不再帶 include_accepted。"""
        for i in range(120):
            bid = f"M{i}"
            self.b.jobs.append({"id": bid, "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
            self.b.board_status[bid] = "accepted"
        for i in range(6):
            self.b.jobs.append({"id": f"MQ{i}", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.con.execute("DELETE FROM jetjobs")
        self.con.execute("DELETE FROM leases")
        runner = JobRunner(self.s)
        runner.board = self.b
        runner._scan_board()
        local = {r[0] for r in self.con.execute("SELECT board_id FROM jetjobs WHERE board_id IS NOT NULL")}
        n = sum(1 for i in range(120) if f"M{i}" in local)
        print(f"\nJOB_WINDOW_RECOVER_MANY n={n} lost={120 - n} queued_taken={sum(1 for i in range(6) if f'MQ{i}' in local)}", flush=True)
        self.assertEqual(n, 120)
        self.assertEqual(sum(1 for i in range(6) if f"MQ{i}" in local), 4)          # queued 照舊每輪 4 張
        self.assertTrue(runner._accepted_recovered)
        self.assertEqual(sum(1 for g in self.b.gets if "include_accepted=1" in g), 3)  # 120 張＝3 頁
        runner._scan_board()
        self.assertNotIn("include_accepted", self.b.gets[-1])
        time.sleep(0.3)
        runner._collect_reports()
        self.assertFalse(any(r["id"].startswith("M") and not r["id"].startswith("MQ") and r["status"] == "accepted"
                             for r in self.b.reports))

    def test_accepted_rejected_by_old_board_not_retried(self):
        """舊版看板不收 accepted（400）：不存成重送，不佔重送名額；之後 running／結束回報照常。"""
        self.b.reject_accepted = True
        self.b.jobs.append({"id": "OB1", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.s.jetjobs._scan_board()
        time.sleep(0.3)
        self.s.jetjobs._collect_reports()
        self.assertIsNone(self.con.execute("SELECT report FROM jetjobs WHERE board_id='OB1'").fetchone()[0])
        self.s.jetjobs._flush_reports()
        self.assertEqual(self.b.reports, [])                     # 沒有重送
        self.b.reject_accepted = False
        self.assertEqual(self.run_until_done(), "pass")          # 開跑、結束照常（本機沒有綁核權限時這段只在開發機過）
        self.assertEqual([r["status"] for r in self.b.reports], ["running", "pass"])

    def test_failed_accepted_does_not_overwrite_stored_report(self):
        """accepted 送失敗回來時本地已存著別的回報（例如 running 送失敗），或單已不在 queued：不蓋掉、不存。"""
        self.b.jobs.append({"id": "OW1", "branch": "dev/x", "spec": {"cmd": "true", "cores": 1, "est_s": 5}})
        self.s.jetjobs._scan_board()
        rid = self.con.execute("SELECT id FROM jetjobs WHERE board_id='OW1'").fetchone()[0]
        time.sleep(0.3)
        self.s.jetjobs._collect_reports()
        running = json.dumps({"id": "OW1", "status": "running"})
        self.con.execute("UPDATE jetjobs SET report=? WHERE id=?", (running, rid))
        jr = self.s.jetjobs
        jr._done.put((rid, {"id": "OW1", "status": "accepted"}, None, OSError("連不上")))
        jr._collect_reports()
        self.assertEqual(self.con.execute("SELECT report FROM jetjobs WHERE id=?", (rid,)).fetchone()[0], running)
        self.con.execute("UPDATE jetjobs SET report=NULL, status='running' WHERE id=?", (rid,))
        jr._done.put((rid, {"id": "OW1", "status": "accepted"}, None, OSError("連不上")))
        jr._collect_reports()
        self.assertIsNone(self.con.execute("SELECT report FROM jetjobs WHERE id=?", (rid,)).fetchone()[0])
        self.con.execute("UPDATE jetjobs SET status='queued' WHERE id=?", (rid,))
        jr._done.put((rid, {"id": "OW1", "status": "accepted"}, None, OSError("連不上")))
        jr._collect_reports()                                     # 還在 queued、沒有別的回報：照舊存起來重送
        self.assertIn("accepted", self.con.execute("SELECT report FROM jetjobs WHERE id=?", (rid,)).fetchone()[0])

    def test_job_window_cancel_after(self):
        """已回報 accepted、在本地等核時才被取消：下一輪領單帶回取消清單，本地列直接結束、沒開過行程、沒回報 running；
        之後核空出來也不會開跑。"""
        self.b.jobs.append({"id": "CA1", "branch": "dev/x", "spec": {"cmd": "sleep 30", "cores": 1, "est_s": 60}})
        jr = self.s.jetjobs
        jr._scan_board()                                          # 收進本地佇列、背景回報 accepted（不 step：租約還沒授予＝等核）
        for _ in range(60):
            jr._collect_reports()
            if self.b.board_status.get("CA1") == "accepted":
                break
            time.sleep(0.05)
        accepted_ok = self.b.board_status.get("CA1") == "accepted"
        self.b.board_status["CA1"] = "cancelled"                  # 送單的人在等核期間取消
        self.b.cancel_at["CA1"] = int(time.time())
        jr._scan_board()
        for _ in range(10):                                       # 核本來就空：照常 step，確認不會開跑
            self.step()
            time.sleep(0.05)
        row = self.con.execute("SELECT status, started_at FROM jetjobs WHERE board_id='CA1'").fetchone()
        lease = self.con.execute("SELECT l.status FROM leases l JOIN jetjobs j ON j.lease_id=l.id WHERE j.board_id='CA1'").fetchone()
        ran = any(r.get("id") == "CA1" and r.get("status") == "running" for r in self.b.reports)
        ok = 1 if (accepted_ok and row and row[0] == "cancelled" and row[1] is None and not ran
                   and lease and lease[0] != "granted") else 0
        print(f"\nJOB_WINDOW_CANCEL_AFTER ok={ok} accepted={int(accepted_ok)} local={row[0] if row else None} "
              f"started={row[1] if row else None} ran={int(ran)} lease={lease[0] if lease else None}", flush=True)
        self.assertEqual(ok, 1)

    def test_job_envinvalid_three_cases(self):
        """TOOL-JET-JOB-ENVINVALID：rc 3 且 log 有行首 VERDICT ENV_INVALID 才 invalid；
        rc 3 沒那行、或有那行 rc 不是 3，照舊 fail。"""
        cases = [
            ("EI1", "printf 'VERDICT ENV_INVALID no_env\\n'; exit 3", "invalid", 3),
            ("EI2", "printf 'hello\\n'; exit 3", "fail", 3),
            ("EI3", "printf 'VERDICT ENV_INVALID no_env\\n'; exit 1", "fail", 1),
        ]
        ok = 0
        for bid, cmd, expect, expect_rc in cases:
            self.b.jobs.append({"id": bid, "branch": "dev/x",
                                "spec": {"cmd": cmd, "cores": 1, "est_s": 10}})
            got = self.run_until_done()
            fin = self.b.reports[-1] if self.b.reports else {}
            result = fin.get("result") or {}
            case_ok = (got == expect and fin.get("status") == expect
                       and result.get("exit_code") == expect_rc)
            if expect == "invalid":
                case_ok = case_ok and "VERDICT ENV_INVALID" in (result.get("reason") or "")
            ok += 1 if case_ok else 0
        print(f"\nJOB_ENVINVALID_TEST n=3 ok={ok}", flush=True)
        self.assertEqual(ok, 3)
