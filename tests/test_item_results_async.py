"""逐項結果改由背景執行緒送（TOOL-BOARD-JOBS-PAGE-BATCH，Opus High 12-19 16:45 裁定第 6 節）：
主迴圈只丟記憶體佇列、不等網路；佇列最多 3 輪；送出端例外不讓執行緒死，死了下一輪重開。"""
import os
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from jet import config, db, item_results, store
from jet.executor import JobResult
from jet.notify import NotifyError
from jet.scheduler import Scheduler
from tests.fakes import FakeExecutor, FakeRepo
from tests.test_item_results import ItemsExecutor


def red_rows(n, tag="a"):
    return [{"item": f"{tag}{k}", "result_name": f"r{k}", "status": "fail", "source": "bg_gate",
             "branch": "main", "commit_sha": tag, "created_at": 5} for k in range(n)]


def wait_until(cond, timeout=5.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


class MainLoopDoesNotWait(unittest.TestCase):
    def mk(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        d = {"git": {"remote": "x"}, "paths": {"state_dir": os.path.join(self.t.name, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "limits": {"batch_max": 16},
             "jobs": {"enabled": False, "url": "https://board.example", "token_file": ""}}
        self.cfg = config.parse(d)
        self.con = db.connect(os.path.join(self.t.name, "a.sqlite"))
        self.addCleanup(self.con.close)
        self.repo = FakeRepo()
        self.ex = ItemsExecutor(self.repo)
        self.s = Scheduler(self.cfg, self.con, self.repo, self.ex, clock=lambda: 1000.0,
                           foreign_busy=lambda cores, pgids: set())
        self.release = threading.Event()
        self.addCleanup(self.release.set)   # 收尾放掉卡住的假送出端
        self.entered = []

    def test_1_slow_poster_main_loop_returns_under_half_second(self):
        """① 假送出端每次睡 30 秒：主迴圈丟佇列那一步 <0.5 秒返回（牆上時間）。"""
        self.mk()

        def poster(url, payload, timeout, headers):
            self.entered.append(len(payload["items"]))
            self.release.wait(30)

        self.s.item_results_poster = poster
        j = SimpleNamespace(kind="baseline", branch="main", head_sha="m0")
        res = JobResult("fail", 1, ["t1"], item_results=[
            {"item": "job_t1", "result_name": "t1", "status": "fail", "dep_key": ""}])
        t0 = time.monotonic()
        self.s._post_item_results(j, res)
        took = time.monotonic() - t0
        self.assertLess(took, 0.5, f"主迴圈等了 {took:.2f} 秒")
        self.assertTrue(wait_until(lambda: self.entered), "背景沒送")   # 確定真的有送、只是不在主迴圈等

    def test_2_hung_sender_main_loop_runs_three_rounds(self):
        """② 假 DNS 卡住（送出端整個阻塞）：主迴圈照常跑完 3 圈背景整輪。"""
        self.mk()
        self.repo.main_red = {"t9"}

        def poster(url, payload, timeout, headers):
            self.entered.append(len(payload["items"]))
            self.release.wait(3600)            # 一直卡住，直到測試收尾

        self.s.item_results_poster = poster
        rounds = []
        real = self.s._post_item_results

        def counting(j, res):
            rounds.append(j.kind)
            real(j, res)
            self.repo.main = f"m{len(rounds)}"   # main 換頭 → 下一圈再跑一輪背景整輪

        self.s._post_item_results = counting
        t0 = time.monotonic()
        for _ in range(200):
            self.s.tick()
            if rounds.count("baseline") >= 3:
                break
        took = time.monotonic() - t0
        self.assertGreaterEqual(rounds.count("baseline"), 3, rounds)
        self.assertLess(took, 10.0, f"主迴圈三圈花了 {took:.2f} 秒")
        self.assertTrue(wait_until(lambda: self.entered), "背景沒開始送")


class SenderQueue(unittest.TestCase):
    def setUp(self):
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        self.sent = []
        self.entered = threading.Event()

    def blocking_poster(self, url, payload, timeout, headers):
        self.entered.set()
        self.release.wait(30)
        self.sent.append(payload["items"])

    def test_3_queue_full_drops_oldest_round(self):
        """③ 佇列滿（3 輪）丟最舊一輪、印 pending_drop。"""
        s = item_results.ItemResultsSender()
        self.assertEqual(item_results.PENDING_MAX_ROUNDS, 3)
        with self.assertLogs("jet", level="INFO") as cm:
            s.submit(red_rows(2, "r0"), "https://board.example", "", self.blocking_poster)
            self.assertTrue(self.entered.wait(5))                  # r0 已在送（不算在佇列裡）
            for k in range(1, 5):                                  # r1..r4 排隊：r1 被擠掉
                s.submit(red_rows(k, f"r{k}"), "https://board.example", "", self.blocking_poster)
            self.release.set()
            self.assertTrue(s.wait_idle(10))
        self.assertIn("WARNING:jet:ITEM_RESULTS pending_drop n=1", cm.output)
        # 照順序送，最舊的 r1 丟掉；第 8 節起丟掉那輪先補一筆記號列（commit 同 r1）再送 r2
        self.assertEqual([(b[0]["commit_sha"], b[0]["result_name"]) for b in self.sent],
                         [("r0", "r0"), ("r1", "ITEM_RESULTS_INCOMPLETE"), ("r2", "r0"), ("r3", "r0"), ("r4", "r0")])
        self.assertFalse(s.drop_pending())

    def test_8_four_rounds_unsent_then_first_post_after_recovery_is_marker(self):
        """第 8 節：連續 4 輪送不出（佇列滿丟 1 輪）→ 看板恢復後第一筆送出的是記號列、旗標清掉。"""
        state = {"down": True}
        log_posts = []

        def poster(url, payload, timeout, headers):
            self.entered.set()
            self.release.wait(30)                       # 第 1 輪卡在送出中，好讓後面幾輪排滿佇列
            log_posts.append((state["down"], payload["items"]))
            if state["down"]:
                raise NotifyError("送不出去：timed out")

        s = item_results.ItemResultsSender(sleep=lambda x: None)
        with self.assertLogs("jet", level="INFO") as cm:
            s.submit(red_rows(1, "q1"), "https://board.example", "", poster)
            self.assertTrue(self.entered.wait(5))
            for k in range(2, 6):                       # q2..q5 排隊：佇列只留 3 輪，q2 被丟
                s.submit(red_rows(1, f"q{k}"), "https://board.example", "", poster)
            self.assertTrue(s.drop_pending())
            self.release.set()                          # 看板仍掛著：q1、q3、q4、q5 全送不出（連續 4 輪）
            self.assertTrue(s.wait_idle(10))
            self.assertTrue(s.drop_pending())           # 記號列也沒送成，旗標留著
            self.assertFalse([1 for down, _ in log_posts if not down])
            state["down"] = False                       # 看板恢復，下一輪
            s.submit(red_rows(1, "q6"), "https://board.example", "", poster)
            self.assertTrue(s.wait_idle(10))
        after = [items for down, items in log_posts if not down]
        self.assertEqual(after[0], [item_results.incomplete_marker(red_rows(1, "q2"))])   # 恢復後第一筆＝丟掉那輪的記號列
        self.assertEqual([b[0]["commit_sha"] for b in after[1:]], ["q6"])
        self.assertFalse(s.drop_pending())
        self.assertIn("WARNING:jet:ITEM_RESULTS pending_drop n=1", cm.output)
        self.assertIn("INFO:jet:ITEM_RESULTS drop_marker_ok", cm.output)

    def test_8b_marker_fails_flag_kept_and_retried_next_round(self):
        """第 8 節：記號列送失敗照記號列規則重試（3 次）、旗標留著，下一輪送東西前再補。"""
        s = item_results.ItemResultsSender(sleep=lambda x: None)
        gate = threading.Event()
        calls = []
        state = {"down": True}

        def poster(url, payload, timeout, headers):
            gate.wait(30)
            calls.append((state["down"], payload["items"][0]["result_name"]))
            if state["down"]:
                raise NotifyError("對方回 503")

        with self.assertLogs("jet", level="INFO") as cm:
            for k in range(1, 6):                       # 執行緒卡在 g1，g2 被擠掉
                s.submit(red_rows(1, f"g{k}"), "https://board.example", "", poster)
            gate.set()
            self.assertTrue(s.wait_idle(10))
            self.assertTrue(s.drop_pending())           # 看板一直壞：記號列沒送成，旗標留著
            self.assertTrue(any("ITEM_RESULTS marker_fail tries=3" in m for m in cm.output))
            state["down"] = False
            s.submit(red_rows(1, "g6"), "https://board.example", "", poster)
            self.assertTrue(s.wait_idle(10))
        ok_calls = [name for down, name in calls if not down]
        self.assertEqual(ok_calls, ["ITEM_RESULTS_INCOMPLETE", "r0"])   # 恢復後先補記號列，再送 g6
        self.assertFalse(s.drop_pending())

    def test_no_reds_not_queued(self):
        s = item_results.ItemResultsSender()
        self.assertFalse(s.submit([{"item": "x", "status": "pass"}], "https://board.example", "", self.blocking_poster))
        self.assertTrue(s.wait_idle(1))
        self.assertEqual(self.sent, [])

    def test_5a_sender_exception_swallowed_thread_keeps_going(self):
        """⑤ 送出端丟例外：吞掉印一行，執行緒照樣送下一輪。"""
        s = item_results.ItemResultsSender()
        calls = []
        real = item_results.post_item_results

        def flaky(rows, *a, **kw):
            calls.append(rows[0]["commit_sha"])
            if len(calls) == 1:
                raise RuntimeError("壞掉")
            return real(rows, *a, **kw)

        got = []
        with mock.patch.object(item_results, "post_item_results", flaky), self.assertLogs("jet", level="INFO") as cm:
            s.submit(red_rows(1, "x1"), "https://board.example", "", lambda u, p, t, h: got.append(p))
            s.submit(red_rows(1, "x2"), "https://board.example", "", lambda u, p, t, h: got.append(p))
            self.assertTrue(s.wait_idle(5))
        self.assertEqual(calls, ["x1", "x2"])
        self.assertEqual(len(got), 1)
        self.assertTrue(any("ITEM_RESULTS worker_error why=壞掉" in m for m in cm.output), cm.output)

    def test_5b_dead_thread_restarted_on_next_submit(self):
        """⑤ 執行緒死了（連 BaseException 都擋不住時）：下一輪丟佇列時重開並印 worker_restart。"""
        s = item_results.ItemResultsSender()

        def die(rows, *a, **kw):
            raise SystemExit("殺掉執行緒")

        with mock.patch.object(item_results, "post_item_results", die):
            s.submit(red_rows(1, "d1"), "https://board.example", "", lambda *a: None)
            self.assertTrue(wait_until(lambda: not s.alive()), "執行緒沒死，樣本不成立")
        got = []
        with self.assertLogs("jet", level="INFO") as cm:
            s.submit(red_rows(1, "d2"), "https://board.example", "", lambda u, p, t, h: got.append(p["items"]))
            self.assertTrue(s.wait_idle(5))
        self.assertIn("WARNING:jet:ITEM_RESULTS worker_restart", cm.output)
        self.assertEqual([b[0]["commit_sha"] for b in got], ["d2"])

    def test_single_daemon_thread(self):
        s = item_results.ItemResultsSender()
        for k in range(3):
            s.submit(red_rows(1, f"s{k}"), "https://board.example", "", self.blocking_poster)
        names = [t for t in threading.enumerate() if t.name == item_results.SENDER_THREAD_NAME and t.is_alive()
                 and getattr(t, "_jet_sender", None) is s]
        self.assertEqual(len(names), 1)
        self.assertTrue(names[0].daemon)


if __name__ == "__main__":
    unittest.main()
