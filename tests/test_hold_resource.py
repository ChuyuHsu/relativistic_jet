"""二分／驗證探測被資源擋住時不升優先（TOOL-JET-HOLD-RESOURCE）：
①碟 blocked 時 hold=None 且一般租約照授、JET_HOLD_SKIP 同因只印第一次；
②elevated 超過 lease_aging_s 沒派工就放掉 hold（JET_HOLD_RELEASE 只印一次）；
③資源夠、核空出來有派工時照舊升 hold 且 baseline 真的開跑。
"""
import json
import logging
import unittest
from contextlib import contextmanager

from jet import ops, store
from tests.test_scheduler import Base as SchedBase


@contextmanager
def capture_jet_log():
    msgs = []

    class Capture(logging.Handler):
        def emit(self, record):
            msgs.append(record.getMessage())

    logger = logging.getLogger("jet")
    old_level = logger.level
    handler = Capture()
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        yield msgs
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)


class HoldResTest(SchedBase):
    def mk2(self, **over):
        wf = over.pop("workflow", {"mode": "direct_merge", "loop": {"enabled": True}})
        s = self.mk(workflow=wf, **over)
        self.now = [1000.0]
        s.clock = lambda: self.now[0]
        return s

    def _bisect(self):
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["t"], "cands": ["a", "b"], "lo": -1, "hi": 1, "phase": "bisect",
             "queue": [], "red_sha": "x"}))

    def test_hold_res_case1_disk_blocked_no_hold(self):
        s = self.mk2(cores={"pool": "0-7", "selftest_cores": 2, "batch_cores": 2, "reserve_for_selftest": 2})
        self._bisect()
        s.resources_ok = lambda: False            # 碟 blocked：tick 在派工前 return，探測派不出去
        lid = ops.apply(self.con, "lease", {"owner": "n", "cores": 1, "est_s": 60, "prio": "normal"},
                        "t", self.now[0])["id"]
        with capture_jet_log() as msgs:
            s.tick()
            s.tick()
        skips = [m for m in msgs if m.startswith("JET_HOLD_SKIP")]
        status = self.con.execute("SELECT status FROM leases WHERE id=?", (lid,)).fetchone()[0]
        probes = self.con.execute("SELECT COUNT(*) FROM runs WHERE kind='loopprobe'").fetchone()[0]
        ok = (s.leases.hold_prio is None and status == "granted" and probes == 0
              and skips == ["JET_HOLD_SKIP why=disk"] and "loopprobe" in s._loop_elevated_kinds())
        print(f"HOLD_RES_TEST case=1 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, f"hold={s.leases.hold_prio} status={status} skips={skips} probes={probes}")

    def test_hold_res_case2_timeout_releases_hold(self):
        # loop cores 99 大於池子：探測永遠派不出去、一直 elevated，等超過 lease_aging_s 就該放掉
        wf = {"mode": "direct_merge", "loop": {"enabled": True, "cores": 99}}
        s = self.mk2(workflow=wf, cores={"pool": "0-7", "selftest_cores": 2, "batch_cores": 2,
                                         "reserve_for_selftest": 2})
        self._bisect()
        with capture_jet_log() as msgs:
            s.tick()
            first_hold = s.leases.hold_prio
            self.now[0] += s.cfg.lease_aging_s + 1
            s.tick()
            second_hold = s.leases.hold_prio
            s.tick()
            third_hold = s.leases.hold_prio
        releases = [m for m in msgs if m.startswith("JET_HOLD_RELEASE")]
        ok = (first_hold == 2 and second_hold is None and third_hold is None and len(releases) == 1
              and releases[0].startswith(f"JET_HOLD_RELEASE kind=loopprobe stage=bisect waited={s.cfg.lease_aging_s + 1}"))
        print(f"HOLD_RES_TEST case=2 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, f"first={first_hold} second={second_hold} third={third_hold} releases={releases}")

    def test_hold_res_case3_normal_hold_and_dispatch(self):
        s = self.mk2(cores={"pool": "0-7", "selftest_cores": 2, "batch_cores": 2, "reserve_for_selftest": 2})
        hog = ops.apply(self.con, "lease", {"owner": "hog", "cores": 7, "est_s": 10000, "max_s": 10000},
                        "t", self.now[0])["id"]
        s.tick()                                  # 先讓 hog 拿核（此時還沒 stale、沒升 hold）
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 3 * 3600))
        with capture_jet_log() as msgs:
            s.tick()                              # 資源夠、baseline 等核：照舊升 hold 到 normal
            held = s.leases.hold_prio
        noisy = [m for m in msgs if m.startswith(("JET_HOLD_SKIP", "JET_HOLD_RELEASE"))]
        ops.apply(self.con, "lease-release", {"id": hog}, "t", self.now[0])
        for _ in range(5):
            s.tick()
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM runs")]
        ok = held == 2 and "baseline" in kinds and not noisy
        print(f"HOLD_RES_TEST case=3 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, f"held={held} kinds={kinds} noisy={noisy}")


if __name__ == "__main__":
    unittest.main()
