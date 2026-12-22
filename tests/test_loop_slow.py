"""主迴圈慢時不誤判租約心跳（TOOL-JET-LOOP-SLOW，判法見 jet/leases.py 檔頭）：
①上一輪主迴圈 300 秒、剛授予的租約不 lost；②主迴圈正常、持有者 181 秒沒心跳照樣 lost；
③JET_SLOW_STEP 只在慢的那輪印、快的輪不印（且印在原警告之後），慢輪耗時有餵給租約簿。
"""
import logging
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from jet import db, serve
from tests.test_leases import LeaseBase


class LoopSlowLeaseTest(LeaseBase):
    def test_loop_slow_case1_slow_prev_loop_not_lost(self):
        self.mk(lease_heartbeat_s=180)
        r = self.op("lease", owner="a", cores=2, est_s=1000)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "granted")
        self.s.leases.note_prev_loop_s(300)      # 授予那一輪主迴圈耗時 300 秒（serve 量到餵進來的值）
        self.now += 300
        self.s.tick()
        ok = self.lease(r)["status"] == "granted"
        print(f"LOOP_SLOW_TEST case=1 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok)

    def test_loop_slow_case2_dead_holder_lost(self):
        self.mk(lease_heartbeat_s=180)
        r = self.op("lease", owner="a", cores=2, est_s=1000)["id"]
        self.s.tick()
        self.assertEqual(self.lease(r)["status"], "granted")
        self.now += 181                          # 主迴圈正常（prev_loop_s 維持 0）、181 秒沒心跳
        self.s.tick()
        ok = self.lease(r)["status"] == "lost"
        print(f"LOOP_SLOW_TEST case=2 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok)


class LoopSlowStepTest(unittest.TestCase):
    def test_loop_slow_case3_slow_step_prints(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        con = db.connect(os.path.join(t.name, "a.sqlite"))
        self.addCleanup(con.close)
        clock = [0.0]
        advance = [15.0]                          # drain 這段要花掉的假秒數（慢輪改，快輪歸零）
        noted = []                                # serve 餵給租約簿的每輪耗時
        srv = serve.Server.__new__(serve.Server)
        srv.now = lambda: 1000.0
        srv.con = con
        srv.cfg = object()
        srv.wq = SimpleNamespace(
            drain=lambda c, now, pre_commit=None: clock.__setitem__(0, clock[0] + advance[0]),
            pending=lambda: 0)
        srv.watcher = SimpleNamespace(poll=lambda: (srv.cfg, None))
        srv.notifier = SimpleNamespace(tick=lambda c, now: None)
        srv.backups = SimpleNamespace(tick=lambda c, now: 1, last_error="")
        srv.scheduler = SimpleNamespace(
            tick=lambda: None,
            leases=SimpleNamespace(note_prev_loop_s=noted.append))

        def run():
            msgs = []

            class Capture(logging.Handler):
                def emit(self, record):
                    msgs.append(record.getMessage())

            handler = Capture(logging.WARNING)
            logger = logging.getLogger("jet")
            old_level = logger.level
            logger.addHandler(handler)
            logger.setLevel(logging.WARNING)
            try:
                with mock.patch.object(serve.time, "monotonic", lambda: clock[0]):
                    srv.step()
            finally:
                logger.removeHandler(handler)
                logger.setLevel(old_level)
            return msgs

        slow = run()
        advance[0] = 0.0
        fast = run()
        slow_lines = [m for m in slow if m.startswith("JET_SLOW_STEP")]
        warn_idx = next((i for i, m in enumerate(slow) if "主迴圈這一輪花了" in m), -1)
        slow_idx = next((i for i, m in enumerate(slow) if m.startswith("JET_SLOW_STEP")), -1)
        ok = (len(slow_lines) == 1 and warn_idx >= 0 and slow_idx > warn_idx
              and "total=15.0" in slow_lines[0] and "segs=drain:15.0" in slow_lines[0]
              and not any(m.startswith("JET_SLOW_STEP") for m in fast)
              and not any("主迴圈這一輪花了" in m for m in fast)
              and noted == [15.0, 0.0])
        print(f"LOOP_SLOW_TEST case=3 ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, f"slow={slow} fast={fast} noted={noted}")


if __name__ == "__main__":
    unittest.main()
