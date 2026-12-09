"""測試工作分支 jetjob/*：輪詢、租核跑、結果寫回結果分支、刪工作分支、逾時、設定錯、推新提交取消舊的。"""
import json
import os
import shutil
import tempfile
import time
import unittest

from jet import config, db, leases
from jet.gitops import GitRepo
from jet.scheduler import Scheduler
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
             "cores": {"pool": "92-95", "selftest_cores": 1, "batch_cores": 1},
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
