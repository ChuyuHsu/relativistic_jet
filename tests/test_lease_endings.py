"""租約的各種結束情況（docs/LEASES.md 第 3 節的總表）：每一種都要停掉名下行程、而且行程真的沒了才放核。
全部用 sleep 之類的假行程；不碰任何真實專案。"""
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from jet import cores as jcores, leases, ops
from jet.scheduler import Scheduler
from tests.fakes import FakeRepo, FakeExecutor
from tests.test_leases import LeaseBase

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REAL_KILL_GROUP = leases._kill_group
REAL_KILL_PID = leases._kill_pid


def spawn(tc, args, env=None):
    """自成行程群組的假行程；測完一定收掉。"""
    p = subprocess.Popen(args, start_new_session=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def cleanup():
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            p.wait(5)
        except Exception:
            pass
    tc.addCleanup(cleanup)
    return p


def alive(pid) -> bool:
    return leases.proc_tag(pid) is not None


def wait_gone(proc, pgid=None, secs=10.0) -> bool:
    """等到群組沒有活行程（自己的子行程順便收掉殭屍）。"""
    pgid = pgid or proc.pid
    t0 = time.time()
    while time.time() - t0 < secs:
        if proc is not None:
            proc.poll()
        if not jcores.group_members(pgid):
            return True
        time.sleep(0.05)
    return False


def reap_events(con):
    return [r[0] for r in con.execute("SELECT detail FROM events WHERE kind='lease_reap' ORDER BY id")]


class EndBase(LeaseBase):
    """排隊器端：假時鐘＋真的假行程。"""

    def mk(self, pool="0-7", **lim):
        lim.setdefault("lease_heartbeat_s", 60)
        return super().mk(pool, **lim)

    def granted(self, cores=2, **kw):
        lid = self.op("lease", owner="w", cores=cores, est_s=kw.pop("est_s", 1000), **kw)["id"]
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "granted")
        return lid

    def busy(self, lid):
        return set(self.lease(lid)["cores"]) <= self.s.pool.busy and bool(self.lease(lid)["cores"])

    def record_kills(self, real=True):
        sent = []

        def kg(pg, sig):
            sent.append((pg, sig))
            if real:
                REAL_KILL_GROUP(pg, sig)

        def kp(pid, sig):
            sent.append((pid, sig))
            if real:
                REAL_KILL_PID(pid, sig)
        leases._kill_group, leases._kill_pid = kg, kp
        self.addCleanup(lambda: setattr(leases, "_kill_group", REAL_KILL_GROUP))
        self.addCleanup(lambda: setattr(leases, "_kill_pid", REAL_KILL_PID))
        return sent


class ServerSideEndings(EndBase):
    def test_lost_lease_kills_group(self):
        """客戶端活著但卡死（不心跳）：心跳保底到了收回、殺群組，群組沒了才放核，紀錄留一行。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])                      # 卡死的客戶端：行程還在，不心跳
        work = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        self.now += 59
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "granted")
        self.now += 2                                               # 61 秒沒心跳 > 60
        self.s.tick()
        self.assertTrue(self.busy(lid))                             # 送了 TERM，群組還沒確認沒了：核不放
        self.assertTrue(wait_gone(work))
        self.now += 1
        self.s.tick()
        L = self.lease(lid)
        self.assertEqual(L["status"], "lost")
        self.assertFalse(set(L["cores"]) & self.s.pool.busy)
        ev = reap_events(self.con)
        self.assertEqual(len(ev), 1)
        self.assertIn(f"pgid {work.pid}", ev[0])
        self.assertIn("TERM", ev[0])
        self.assertIn("60 秒沒心跳", ev[0])

    def test_client_killed_reclaims_now(self):
        """客戶端被 kill -9、指令還在跑：不等心跳，當輪收回殺群組，群組空的那一輪放核。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        work = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()                                               # 時間沒動：不是心跳逾時
        self.assertTrue(self.busy(lid))
        self.assertTrue(wait_gone(work))
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)
        self.assertIn("客戶端行程不在了", reap_events(self.con)[0])

    def test_group_empty_releases(self):
        """指令跑完、客戶端卡住沒歸還：名下連續兩輪沒有活行程就放核。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        work = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        self.s.tick()
        os.kill(work.pid, signal.SIGKILL)
        self.assertTrue(wait_gone(work))
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "granted")      # 第一輪先記著
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "released")
        self.assertFalse(self.s.pool.busy)
        self.assertTrue(alive(client.pid))                          # 客戶端不殺

    def test_escaped_child_swept_by_server(self):
        """客戶端被 kill -9，指令的子行程 setsid 跑出群組：靠租約記號找到、一起停掉才放核。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        lid = self.granted()
        env = dict(os.environ, JET_LEASE_ID=leases.mark_of(self.con, lid))
        work = spawn(self, ["sleep", "600"], env=env)
        esc = spawn(self, ["sleep", "600"], env=env)                # 另一個工作階段，不在群組裡
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()
        self.assertTrue(wait_gone(work) and wait_gone(esc))
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)

    def test_timeout_releases_when_empty(self):
        """超過租約秒數：TERM 後每輪看一次，群組一空就放，不等滿寬限、不必 KILL。"""
        self.mk(lease_grace_s=30)
        sent = self.record_kills()
        work = spawn(self, ["sleep", "600"])
        lid = self.granted(est_s=10, max_s=10)
        self.op("lease-heartbeat", id=lid, pgid=work.pid)
        self.now += 11
        self.s.tick()
        self.assertEqual(sent, [(work.pid, signal.SIGTERM)])
        self.assertTrue(self.busy(lid))
        self.assertTrue(wait_gone(work))
        self.now += 1
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "expired")
        self.assertFalse(self.s.pool.busy)
        self.assertEqual(len(sent), 1)                              # 沒送 KILL

    def test_term_ignored_killed(self):
        """TERM 不理：寬限到了 KILL，群組空了才放核。"""
        self.mk(lease_grace_s=5)
        ready = os.path.join(self.t.name, "ready")
        work = spawn(self, [sys.executable, "-c",
                            "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);"
                            f"open({ready!r},'w').close();time.sleep(600)"])
        for _ in range(200):
            if os.path.exists(ready):
                break
            time.sleep(0.05)
        client = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()                                               # TERM
        time.sleep(0.3)
        self.now += 1
        self.s.tick()
        self.assertTrue(alive(work.pid))
        self.assertTrue(self.busy(lid))
        self.now += 5                                               # 寬限到了：KILL
        self.s.tick()
        self.assertTrue(wait_gone(work))
        self.now += 1
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)
        self.assertIn("TERM+KILL", reap_events(self.con)[-1])

    def test_lost_lease_unkillable_quarantines_cores(self):
        """KILL 也殺不掉：核標成待查、不再出租，看得到原因；那一群消失後自動放回。"""
        self.mk(lease_grace_s=5)
        self.record_kills(real=False)                               # 模擬殺不掉
        client = spawn(self, ["sleep", "600"])
        work = spawn(self, ["sleep", "600"])
        lid = self.granted(cores=8)
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()
        self.now += 5
        self.s.tick()                                               # KILL
        self.now += 5
        self.s.tick()                                               # 兩倍寬限還在：待查
        L = self.lease(lid)
        self.assertEqual(L["status"], "lost")
        self.assertEqual(L["reap"], "stuck")
        self.assertIn("核待查", L["end_reason"])
        self.assertTrue(set(L["cores"]) <= self.s.pool.busy)
        other = self.op("lease", owner="o", cores=1, est_s=60)["id"]
        self.s.tick()
        self.assertEqual(self.lease(other)["status"], "waiting")    # 待查的核不出租
        self.assertIn(lid, [r["id"] for r in leases.query(self.con)])   # lease list 列得到
        self.assertEqual(self.s.leases.info()["stuck"][0]["id"], lid)
        self.assertIn("待查", reap_events(self.con)[-1])
        os.killpg(work.pid, signal.SIGKILL)                         # 那一群終於消失
        self.assertTrue(wait_gone(work))
        self.s.tick()
        self.assertEqual(self.lease(lid)["reap"], "done")
        self.s.tick()
        self.assertEqual(self.lease(other)["status"], "granted")

    def test_lost_lease_pid_reuse_not_killed(self):
        """行程號已經是別的行程（啟動時間對不上）：不殺，只放核、記一行。"""
        self.mk()
        sent = self.record_kills()
        stranger = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=stranger.pid)
        tag = self.lease(lid)["pgid_tag"]
        self.con.execute("UPDATE leases SET pgid_tag=? WHERE id=?", (tag.split(":")[0] + ":1", lid))   # 登記的是別的行程
        self.now += 61
        self.s.tick()
        self.assertEqual(sent, [])
        self.assertTrue(alive(stranger.pid))
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)
        self.assertIn("不殺", reap_events(self.con)[-1])

    def test_never_kills_own_group(self):
        """排隊器自己的群組、pgid ≤ 1 絕不殺。"""
        self.mk()
        sent = self.record_kills(real=False)
        lid = self.granted()
        self.con.execute("UPDATE leases SET pgid=? WHERE id=?", (os.getpgrp(), lid))
        self.now += 61
        self.s.tick()
        self.assertEqual(sent, [])
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)

    def test_granted_no_pgid_client_gone(self):
        """核准了但還沒開指令，客戶端就不在：直接結束租約放核。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, client_pid=client.pid)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)

    def test_waiting_lease_dropped_when_client_gone(self):
        """還在等核：客戶端不在就從隊伍拿掉；只心跳不報行程號的，心跳過期也拿掉。"""
        self.mk()
        hog = self.granted(cores=8)
        client = spawn(self, ["sleep", "600"])
        a = self.op("lease", owner="a", cores=1, est_s=60)["id"]
        b = self.op("lease", owner="b", cores=1, est_s=60)["id"]
        c = self.op("lease", owner="c", cores=1, est_s=60)["id"]     # 舊客戶端：從不心跳，照舊排著
        self.op("lease-heartbeat", id=a, client_pid=client.pid)
        self.op("lease-heartbeat", id=b)
        self.s.tick()
        self.assertEqual([self.lease(x)["status"] for x in (a, b, c)], ["waiting"] * 3)
        os.kill(client.pid, signal.SIGKILL)
        client.wait()
        self.s.tick()
        self.assertEqual(self.lease(a)["status"], "cancelled")
        self.now += 61
        self.op("lease-heartbeat", id=hog)                          # 占核的那張照常心跳
        self.s.tick()
        self.assertEqual(self.lease(b)["status"], "cancelled")
        self.assertEqual(self.lease(c)["status"], "waiting")

    def test_restart_readopts(self):
        """排隊器重啟、指令還在跑、客戶端還在：接回繼續管，核不重複出租。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        work = spawn(self, ["sleep", "600"])
        lid = self.granted(cores=6)
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        self.s = self._sched()                                       # 換版
        other = self.op("lease", owner="o", cores=4, est_s=60)["id"]
        self.s.tick()
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "granted")
        self.assertTrue(self.busy(lid))
        self.assertEqual(self.lease(other)["status"], "waiting")
        self.assertTrue(alive(work.pid))

    def test_restart_reaps_finished(self):
        """排隊器停著的時候指令跑完、客戶端也死了：重啟後第一輪就收掉。"""
        self.mk()
        client = spawn(self, ["sleep", "600"])
        work = spawn(self, ["sleep", "600"])
        lid = self.granted()
        self.op("lease-heartbeat", id=lid, pgid=work.pid, client_pid=client.pid)
        for p in (work, client):
            os.kill(p.pid, signal.SIGKILL)
            p.wait()
        self.s = self._sched()
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertFalse(self.s.pool.busy)

    def test_reboot_clears_leases(self):
        """整台重開機過：開機時間晚於核准時間的全部結束、不殺任何東西；等核的客戶端不在就拿掉。"""
        self.mk()
        sent = self.record_kills(real=False)
        lid = self.granted(cores=8)
        self.op("lease-heartbeat", id=lid, pgid=os.getpid() + 100000, client_pid=os.getpid())
        w = self.op("lease", owner="w2", cores=1, est_s=60)["id"]
        self.con.execute("UPDATE leases SET client_pid=99999, client_tag='an-earlier-boot:5' WHERE id=?", (w,))
        self.now += 100
        self.s = self._sched()
        self.s.leases.boot = lambda: self.now - 10                   # 剛開機
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "lost")
        self.assertIn("重開機", self.lease(lid)["end_reason"])
        self.assertEqual(self.lease(w)["status"], "cancelled")
        self.assertEqual(sent, [])
        self.assertFalse(self.s.pool.busy)

    def test_release_idempotent(self):
        """重複歸還、收回後才來歸還、收回後才來心跳：歸還一律成功，心跳回明確的「已結束」。"""
        self.mk()
        lid = self.granted()
        self.assertEqual(self.op("lease-release", id=lid)["status"], "released")
        self.assertEqual(self.op("lease-release", id=lid)["status"], "released")
        with self.assertRaises(ops.OpError) as e:
            self.op("lease-heartbeat", id=lid)
        self.assertEqual(e.exception.code, 409)
        lid2 = self.granted()
        self.now += 61
        self.s.tick()
        self.assertEqual(self.lease(lid2)["status"], "lost")
        self.assertEqual(self.op("lease-release", id=lid2)["status"], "lost")
        with self.assertRaises(ops.OpError) as e:
            self.op("lease-heartbeat", id=lid2)
        self.assertEqual(e.exception.code, 409)

    def test_heartbeat_uses_monotonic_clock(self):
        """系統時間往前跳：心跳與年齡用單調時鐘算，不誤收。"""
        self.mk()
        mono = [5000.0]
        self.s.leases.mono = lambda: mono[0]
        lid = self.granted()
        self.now += 100000                                          # 牆上時間跳了一天多
        mono[0] += 5
        self.s.tick()
        self.assertEqual(self.lease(lid)["status"], "granted")


def _pool4():
    """測試用的四顆核：取這台機器可用核的最後四顆（真的會把指令釘上去）。"""
    aff = sorted(os.sched_getaffinity(0))
    cs = aff[-4:] if len(aff) >= 4 else list(range(os.cpu_count() or 4))[-4:]   # 被釘在少數幾顆核上跑時，用整台的最後四顆
    return ",".join(map(str, cs)), set(cs)


class ClientEndings(unittest.TestCase):
    """端到端：HTTP 介面＋主迴圈＋真的 `jet lease run` 客戶端行程。"""

    def setUp(self):
        from tests.ops_helpers import Running, make_env
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = make_env(self.tmp.name)
        pool, self.poolset = _pool4()
        env["cfg"]["cores"] = {"pool": pool}
        env["cfg"]["limits"] = {"lease_grace_s": 3}
        with open(env["config"], "w", encoding="utf-8") as f:
            json.dump(env["cfg"], f)
        os.makedirs(env["state"], exist_ok=True)
        self.env = env

        def factory(cfg, con, wq):
            repo = FakeRepo()
            return Scheduler(cfg, con, repo, FakeExecutor(repo), foreign_busy=lambda c, p: set())
        self.r = Running(env, factory).__enter__()
        self.addCleanup(self.r.__exit__)
        from jet.client import Client
        self.c = Client(self.r.url, write_key=env["write_key"], read_key=env["read_key"])

    def client(self, *cmd, cores=2):
        p = subprocess.Popen([sys.executable, "-m", "jet", "lease", "run", "--url", self.r.url,
                              "--write-key-file", self.env["wk"], "--owner", "t", "--cores", str(cores),
                              "--est", "60", "--", *cmd], cwd=ROOT, start_new_session=True,
                             stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

        def cleanup():
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except OSError:
                pass
            p.wait()
        self.addCleanup(cleanup)
        return p

    def lease(self):
        rows = self.c.get("/leases?all=1")
        return rows[0] if rows else None

    def until(self, fn, secs=15.0):
        t0 = time.time()
        while time.time() - t0 < secs:
            v = fn()
            if v:
                return v
            time.sleep(0.1)
        self.fail("等不到")

    def running_pgid(self):
        return self.until(lambda: (self.lease() or {}).get("pgid"))

    def assert_freed(self, status):
        L = self.until(lambda: self.lease() if self.lease()["status"] not in ("waiting", "granted")
                       and self.lease().get("reap") in (None, "done") else None)
        self.assertEqual(L["status"], status)
        # 核都回到池子：再開一張要全部四顆的租約馬上拿得到
        lid = self.c.post("/lease", {"owner": "probe", "cores": 4, "est_s": 5})["id"]
        self.until(lambda: self.c.get(f"/leases/{lid}")["status"] == "granted", 5)
        return L

    def test_end_normal(self):
        p = self.client("true")
        self.assertEqual(p.wait(20), 0)
        self.assert_freed("released")

    def test_end_nonzero(self):
        p = self.client("sh", "-c", "exit 3")
        self.assertEqual(p.wait(20), 3)
        self.assert_freed("released")

    def _signal_client(self, sig, rc):
        p = self.client("sleep", "600")
        pg = self.running_pgid()
        time.sleep(0.3)
        os.kill(p.pid, sig)
        self.assertEqual(p.wait(20), rc)
        self.assertFalse(jcores.group_members(pg))                  # 歸還前已經停掉自己那群
        self.assert_freed("released")

    def test_end_sigint(self):
        self._signal_client(signal.SIGINT, 130)

    def test_client_sigterm_releases(self):
        self._signal_client(signal.SIGTERM, 143)

    def test_client_killed_reclaims_now_e2e(self):
        """驗收第一條：客戶端被 kill -9、留下 sleep 600：兩輪內收回、sleep 那一群不在了、核在它們消失後才回池子、紀錄有一行。"""
        p = self.client("sleep", "600")
        pg = self.running_pgid()
        os.kill(p.pid, signal.SIGKILL)
        p.wait()
        t0 = time.time()
        L = self.assert_freed("lost")
        self.assertLess(time.time() - t0, 10)                       # 不等 60 秒心跳
        self.assertFalse(jcores.group_members(pg))
        self.assertIn("客戶端行程不在了", L["end_reason"])
        from jet import maintenance
        con = ops.open_readonly(maintenance.db_path(self.env["state"]))
        self.addCleanup(con.close)
        self.assertTrue([d for d in reap_events(con) if f"pgid {pg}" in d])

    def test_end_children_linger(self):
        """指令結束、同群組子行程還在：客戶端先殺剩下的再歸還。"""
        pidf = os.path.join(self.tmp.name, "child")
        p = self.client("sh", "-c", f"sleep 600 & echo $! > {pidf}; exit 0")
        self.assertEqual(p.wait(30), 0)
        child = int(open(pidf).read())
        self.assertFalse(alive(child))
        self.assert_freed("released")

    def test_escaped_child_swept(self):
        """子行程 setsid 跑出群組：客戶端靠租約記號掃到、殺掉才歸還。"""
        pidf = os.path.join(self.tmp.name, "child")
        p = self.client("sh", "-c", f"setsid sleep 600 & echo $! > {pidf}; sleep 0.5; exit 0")
        self.assertEqual(p.wait(30), 0)
        child = int(open(pidf).read())
        self.assertFalse(alive(child))
        self.assert_freed("released")

    def test_waiting_client_heartbeats(self):
        """等核的客戶端會心跳並報自己的行程號；被 kill -9 後排隊器把它從隊伍拿掉。"""
        hog = self.c.post("/lease", {"owner": "hog", "cores": 4, "est_s": 600})["id"]
        self.until(lambda: self.c.get(f"/leases/{hog}")["status"] == "granted")
        p = self.client("true")
        L = self.until(lambda: next((r for r in self.c.get("/leases") if r["owner"] == "t" and r.get("client_pid")), None))
        os.kill(p.pid, signal.SIGKILL)
        p.wait()
        self.until(lambda: self.c.get(f"/leases/{L['id']}")["status"] == "cancelled")


if __name__ == "__main__":
    unittest.main()
