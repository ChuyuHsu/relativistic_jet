"""FIX-JET-LOOP-WASTE：每圈白等的遠端查詢改看本機副本、開工前先問 can_start（不行就不檢出）、
整池釘住的外人行程逐行程判了不算占用。每案印一行 LOOP_WASTE_TEST case=<名> ok=<0|1> 給驗收表讀。"""
import unittest
from unittest import mock

from jet import cores
from jet.cores import ProcInfo
from tests.fakes import make_executor
from tests.test_cycle import CycleBase
from tests.test_scheduler import Base as SchedBase


def emit(case, ok):
    print(f"\nLOOP_WASTE_TEST case={case} ok={1 if ok else 0}")


class CycleWaste(CycleBase):
    """遠端查詢：平常只看本機副本（FakeRepo.local_heads），副本跟記下的頭不同才上網問一次。"""

    def _setup_stabilize(self, staging_sha="s0", local_staging="s0", remote_staging="s0", tries_next=None):
        self.mk_cyc()
        self.repo.stable = "m0"
        self.repo.local_heads["stable"] = "m0"
        self.repo.staging = remote_staging
        self.repo.local_heads["staging"] = local_staging
        self.s.main = "m0"
        self.set_cyc(state="STABILIZE", staging_sha=staging_sha, cut_at=self.t[0],
                     reds=["x", "y"], fix_tries={"x": 0, "y": 0}, tries_next=tries_next,
                     pending=None, fixes_since_sync=0, last_sync=self.t[0])
        self.repo.branch_sha_calls.clear()

    def test_quiet_no_net(self):
        """停在 STABILIZE、副本跟 staging_sha 一樣，跑 20 圈 branch_sha 被叫 0 次。"""
        self._setup_stabilize()
        for _ in range(20):
            self.s._cycle_tick()
        st = self.cyc()
        ok = (self.repo.branch_sha_calls == [] and st["staging_sha"] == "s0"
              and st["fix_tries"] == {"x": 0, "y": 0} and self.ex.started == [])
        emit("quiet_no_net", ok)
        self.assertTrue(ok, f"calls={self.repo.branch_sha_calls} st={st}")

    def test_staging_moved(self):
        """副本的 staging 換頭 → 問遠端一次以遠端為準，子集開在新頭，修的次數只替 tries_next 的項目加一。"""
        self._setup_stabilize(staging_sha="s0", local_staging="s1", remote_staging="s1", tries_next=["x"])
        self.s._cycle_tick()
        st = self.cyc()
        ok = (self.repo.branch_sha_calls == ["staging"] and st["staging_sha"] == "s1"
              and st["fix_tries"] == {"x": 1, "y": 0}
              and any(j.workdir == "s1" and j.only == "x,y" for j in self.ex.started))
        emit("staging_moved", ok)
        self.assertTrue(ok, f"calls={self.repo.branch_sha_calls} st={st} started={[(j.workdir, j.only) for j in self.ex.started]}")

    def test_stale_ref(self):
        """副本是舊頭、遠端還是原來那個 → 問一次後當沒事：不取消、不加次數、不開子集。"""
        self._setup_stabilize(staging_sha="s0", local_staging="sX", remote_staging="s0", tries_next=["x"])
        self.s._cycle_tick()
        st = self.cyc()
        ok = (self.repo.branch_sha_calls == ["staging"] and st["staging_sha"] == "s0"
              and st["fix_tries"] == {"x": 0, "y": 0} and self.ex.started == [] and not self.ex.cancelled)
        emit("stale_ref", ok)
        self.assertTrue(ok, f"calls={self.repo.branch_sha_calls} st={st} started={self.ex.started}")

    def test_cut_confirm(self):
        """副本 stable 舊、數到超過上限，遠端 stable 已往前 → 不切；遠端也超過 → 照切。"""
        self.mk_cyc(stable="sOld")
        self.repo.local_heads["stable"] = "sOld"
        self.repo.stable = "sNew"                       # 遠端現在的頭（上網問才知道）
        self.repo.wip_by_base = {"sOld": 20, "sNew": 3}
        self.s.main = "m0"
        self.set_cyc(state="ACCUMULATE", cut_at=self.t[0])
        self.repo.branch_sha_calls.clear()
        self.s._cycle_tick()
        no_cut = (self.cyc()["state"] == "ACCUMULATE" and self.repo.staging is None
                  and self.repo.branch_sha_calls == ["stable"])
        self.repo.wip_by_base["sNew"] = 25              # 遠端也超過上限
        self.s._cycle_tick()
        cut = (self.repo.staging == "m0" and self.cyc()["state"] in ("CUT", "FULL_TEST"))
        ok = no_cut and cut
        emit("cut_confirm", ok)
        self.assertTrue(ok, f"no_cut={no_cut} cut={cut} st={self.cyc()} staging={self.repo.staging} calls={self.repo.branch_sha_calls}")


class RefuseNoCheckout(SchedBase):
    def test_refuse_no_checkout(self):
        """can_start 說不行 5 圈：檢出 0 次、runs 0 筆、核都還了（JET_LAUNCH_REFUSE 只印一行）；
        之後可以了 → 下一圈就開起來。"""
        self.mk(policy={"require_approval": False})
        self.ex.can_start_refuse = {"kind": "core_busy", "pid": 4242, "comm": "fake-pin", "aff": 3,
                                     "cores": {1, 2, 3}, "reason": "核被佔用：[1, 2, 3]"}
        self.repo.worktree_calls = 0
        with self.assertLogs("jet", level="INFO") as cm:
            outs = [self.s._launch("selftest", "selftest", "m0", 1, 60, branch="dev/x") for _ in range(5)]
        refuse_lines = [x for x in cm.output if "JET_LAUNCH_REFUSE" in x]
        n_runs = self.con.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        n_ev = self.con.execute("SELECT COUNT(*) FROM events WHERE kind='queue_error'").fetchone()[0]
        refused_ok = (outs == [False] * 5 and self.repo.worktree_calls == 0 and n_runs == 0
                      and not self.s.pool.busy and len(refuse_lines) == 1
                      and "kind=selftest" in refuse_lines[0] and "why=core_busy" in refuse_lines[0]
                      and "pid=4242" in refuse_lines[0] and "comm=fake-pin" in refuse_lines[0]
                      and "aff=3" in refuse_lines[0] and n_ev == 1)
        self.ex.can_start_refuse = None
        launched = self.s._launch("selftest", "selftest", "m0", 1, 60, branch="dev/x")
        n_runs2 = self.con.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        ok = refused_ok and launched and self.repo.worktree_calls == 1 and n_runs2 == 1 and len(self.s.jobs) == 1
        emit("refuse_no_checkout", ok)
        self.assertTrue(ok, f"outs={outs} wt={self.repo.worktree_calls} runs={n_runs}/{n_runs2} ev={n_ev} lines={refuse_lines} launched={launched}")


class WidePin(unittest.TestCase):
    """整池釘住的行程逐行程判：foreign_busy 帶 wide_of 時不算占用，Executor 開工前檢查同規則。"""
    POOL = set(range(10))
    BASE = set(range(64))

    def _procs(self, affs):
        return [ProcInfo(pid, "S", 1, pid, pid, 0, sorted(a)[0]) for pid, a in affs.items()]

    def _foreign(self, affs, wide=True):
        def fake_aff(pid):
            if pid in affs:
                return set(affs[pid])
            raise OSError("no such proc")
        with mock.patch("os.sched_getaffinity", fake_aff):
            return cores.foreign_busy(self.POOL, set(), baseline=set(self.BASE),
                                      procs=self._procs(affs), wide_of=self.POOL if wide else None)

    def _can_start(self, affs):
        def fake_aff(pid):
            if pid in affs:
                return set(affs[pid])
            raise OSError("no such proc")
        ex = make_executor(baseline_cpus=set(self.BASE), pool_cores=set(self.POOL))
        with mock.patch("os.sched_getaffinity", fake_aff), \
                mock.patch("jet.cores.scan_procs", return_value=self._procs(affs)):
            return ex.can_start(sorted(self.POOL), "/tmp")

    def test_wide_pin(self):
        """一個行程綁住整池：不帶 wide_of 時整池被標占用，帶了就不算占用，Executor 也問得到可以開。"""
        wide = {1111: set(self.POOL)}
        ok = (self._foreign(wide, wide=False) == self.POOL and self._foreign(wide) == set()
              and self._can_start(wide) is None)
        emit("wide_pin", ok)
        self.assertTrue(ok)

    def test_wide_plus_narrow(self):
        """同時有綁整池的跟只綁 2 條的：只避開那 2 條。"""
        affs = {1111: set(self.POOL), 2222: {3, 4}}
        refuse = self._can_start(affs)
        ok = (self._foreign(affs) == {3, 4} and refuse is not None
              and refuse.get("kind") == "core_busy" and refuse.get("cores") == {3, 4}
              and refuse.get("pid") == 2222 and refuse.get("aff") == 2)
        emit("wide_plus_narrow", ok)
        self.assertTrue(ok, f"refuse={refuse}")


if __name__ == "__main__":
    unittest.main()
