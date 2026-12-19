"""逐項結果送看板：報告解析、列組裝、送出失敗只印一行不擋判定。"""
import json
import os
import re
import tempfile
import time
import unittest
from types import SimpleNamespace

from jet import config, db, executor, item_results, notify, store
from jet.executor import JobResult
from jet.notify import NotifyError
from jet.scheduler import Scheduler
from tests.fakes import FakeExecutor, FakeRepo


class ReadReportItems(unittest.TestCase):
    def test_maps_statuses_and_dep_key(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "report.json")
            with open(p, "w", encoding="utf-8") as f:
                json.dump({"schema": 1, "items": [
                    {"id": "a", "status": "pass"},
                    {"id": "b", "status": "fail", "job": "job_b", "dep_key": "dk-b"},
                    {"id": "c", "status": "timeout", "depKey": "dk-c"},
                    {"id": "d", "status": "skip"},
                    {"id": "a", "status": "pass", "dep_key": "dk-a2"},   # 同名最後一次為準
                ]}, f)
            self.assertEqual(executor.read_report_items(p), [
                {"item": "", "result_name": "a", "status": "pass", "dep_key": "dk-a2"},
                {"item": "job_b", "result_name": "b", "status": "fail", "dep_key": "dk-b"},
                {"item": "", "result_name": "c", "status": "fail", "dep_key": "dk-c"},
            ])
            self.assertIsNone(executor.read_report_items(os.path.join(d, "missing.json")))


class BuildRows(unittest.TestCase):
    def test_baseline_and_selftest_sources(self):
        res = JobResult("fail", 1, ["t1"], item_results=[
            {"item": "job_t1", "result_name": "t1", "status": "fail", "dep_key": "k1"},
            {"item": "job_t2", "result_name": "t2", "status": "pass", "dep_key": ""},
        ])
        rows = item_results.build_rows("baseline", None, "m0", res, clock=lambda: 10.0)
        self.assertEqual([(r["item"], r["result_name"], r["status"], r["source"], r["branch"], r["created_at"]) for r in rows],
                         [("job_t1", "t1", "fail", "bg_gate", "main", 10000), ("job_t2", "t2", "pass", "bg_gate", "main", 10000)])
        rows = item_results.build_rows("selftest", "dev/x", "s1", res, clock=lambda: 10.0)
        self.assertEqual([r["source"] for r in rows], ["selftest", "selftest"])
        self.assertEqual(item_results.build_rows("point", "dev/x", "s1", res), [])
        self.assertEqual(item_results.build_rows("baseline", None, "m0", JobResult("timeout", None, ["t1"])), [])
        self.assertEqual(item_results.build_rows("baseline", None, "m0", JobResult("infra", 2, [])), [])

    def test_final_failed_items_win_over_report(self):
        # 相對判定把 t1 拿掉後，逐項列裡 t1 記 pass（以最終 failed_items 為準）
        res = JobResult("pass", 0, [], item_results=[{"item": "job_t1", "result_name": "t1", "status": "fail", "dep_key": "k"}])
        rows = item_results.build_rows("baseline", None, "m0", res, clock=lambda: 1.0)
        self.assertEqual(rows[0]["status"], "pass")

    def test_no_report_items_falls_back_to_failed_only(self):
        res = JobResult("fail", 1, ["t9"])
        rows = item_results.build_rows("selftest", "dev/x", "s1", res, clock=lambda: 2.0)
        self.assertEqual([(r["item"], r["result_name"], r["status"], r["dep_key"]) for r in rows], [("", "t9", "fail", "")])


class Destination(unittest.TestCase):
    def test_precedence(self):
        cfg = SimpleNamespace(jobs_url="https://board.example/", jobs_token_file="tok-jobs",
                              source={"url": "https://src.example/api/queue/desired?x=1", "token_file": "tok-src"},
                              notify_destinations=[{"url": "https://n.example/hooks/queue", "token_file": "tok-n"}])
        self.assertEqual(item_results.board_destination(cfg), ("https://board.example", "tok-jobs"))
        cfg.jobs_url = ""
        self.assertEqual(item_results.board_destination(cfg), ("https://src.example", "tok-src"))
        cfg.source = None
        self.assertEqual(item_results.board_destination(cfg), ("https://n.example", "tok-n"))
        cfg.notify_destinations = []
        self.assertEqual(item_results.board_destination(cfg), (None, ""))


class Post(unittest.TestCase):
    def test_success_sends_hook_token(self):
        with tempfile.TemporaryDirectory() as d:
            tf = os.path.join(d, "tok")
            with open(tf, "w", encoding="utf-8") as f:
                f.write("secret-token\n")
            seen = {}

            def poster(url, payload, timeout, headers):
                seen.update(url=url, payload=payload, headers=headers)

            rows = [{"item": "a", "status": "fail"}]   # 15:45 裁定只送紅項：樣本改 fail 列
            self.assertTrue(item_results.post_item_results(rows, "https://board.example/", tf, poster=poster))
            self.assertEqual(seen["url"], "https://board.example/api/item-results")
            self.assertEqual(seen["payload"], {"items": rows})
            self.assertEqual(seen["headers"], {"Authorization": "Bearer secret-token"})

    def test_500_prints_one_line_and_returns_false(self):
        def poster(url, payload, timeout, headers):
            raise NotifyError("對方回 500")

        with self.assertLogs("jet", level="WARNING") as cm:
            ok = item_results.post_item_results([{"item": "a", "status": "fail"}, {"item": "b", "status": "fail"}],
                                                "https://board.example", poster=poster, sleep=lambda s: None)   # 15:45 裁定只送紅項
        self.assertFalse(ok)
        lines = [m for m in cm.output if "ITEM_RESULTS post_fail" in m]
        self.assertEqual(len(lines), 1)
        self.assertIn("ITEM_RESULTS post_fail batch=1/1 n=2 why=對方回 500", lines[0])   # 格式依 12-19 15:20 裁定改帶批號


class PostBatches(unittest.TestCase):
    """分批送（TOOL-BOARD-JOBS-PAGE-BATCH，Opus High 12-19 15:20／15:25／15:45 裁定）：只送紅項、每批 ≤40、
    一批失敗其餘照送並補記號列、空列表不送。"""

    @staticmethod
    def round_rows(n_total, red_idx):
        rows = [{"item": f"i{k}", "result_name": f"r{k}", "status": "pass", "source": "bg_gate", "branch": "main",
                 "commit_sha": "abc", "created_at": 123} for k in range(n_total)]
        for k in red_idx:
            rows[k] = dict(rows[k], status="fail")
        return rows

    def test_limit_within_board_js_and_d1(self):
        js = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "board", "src", "jobs.js")
        with open(js, encoding="utf-8") as f:
            src = f.read()
        i = src.index("'/api/item-results' && req.method === 'POST'")
        m = re.search(r"list\.length\s*>\s*(\d+)", src[i:])
        self.assertIsNotNone(m, "看板 jobs.js item-results POST 找不到 list.length > N 那行")
        self.assertLessEqual(item_results.ITEM_RESULTS_BATCH_MAX, int(m.group(1)))
        self.assertLessEqual(item_results.ITEM_RESULTS_BATCH_MAX, 40)   # D1 Free 每請求 50 次查詢、留 10 次餘裕

    def test_only_reds_sent_in_batches_of_40(self):
        red_idx = list(range(5, 2769, 27))          # 2769 列裡 103 筆紅
        rows = self.round_rows(2769, red_idx)
        calls = []
        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(rows, "https://board.example", poster=lambda u, p, t, h: calls.append(p["items"]))
        self.assertTrue(ok)
        self.assertEqual([len(c) for c in calls], [40, 40, 23])
        sent = [r for c in calls for r in c]
        self.assertEqual(sent, [rows[k] for k in red_idx])   # 只有紅項、不漏不重、順序照舊
        self.assertEqual([m for m in cm.output if "ITEM_RESULTS" in m], ["INFO:jet:ITEM_RESULTS post_ok batches=3 n=103"])

    def test_no_reds_nothing_sent(self):
        calls = []
        self.assertTrue(item_results.post_item_results(self.round_rows(2769, []), "https://board.example",
                                                       poster=lambda *a: calls.append(a)))
        self.assertEqual(calls, [])

    def test_middle_batch_400_others_still_sent_then_marker(self):
        rows = self.round_rows(2769, range(0, 2769, 27))   # 103 筆紅 → 40／40／23
        calls = []

        def poster(url, payload, timeout, headers):
            calls.append(payload["items"])
            if len(calls) == 2:
                raise NotifyError("對方回 400")

        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(rows, "https://board.example", poster=poster, sleep=lambda s: None)
        self.assertFalse(ok)
        self.assertEqual([len(c) for c in calls], [40, 40, 23, 1])   # 三批照送，最後補一筆記號列
        self.assertTrue(all(r["status"] == "fail" for c in calls[:3] for r in c))
        self.assertEqual(calls[-1], [{"item": "", "result_name": "ITEM_RESULTS_INCOMPLETE", "dep_key": "",
                                      "branch": "main", "commit_sha": "abc", "status": "fail", "source": "bg_gate",
                                      "job_id": None, "created_at": 123}])
        lines = [m for m in cm.output if "ITEM_RESULTS" in m]
        self.assertEqual(lines, ["WARNING:jet:ITEM_RESULTS post_fail batch=2/3 n=40 why=對方回 400"])

    def test_marker_retried_then_marker_fail(self):
        rows = [{"item": "a", "status": "fail", "source": "selftest", "created_at": 1}]
        calls, waits = [], []

        def poster(url, payload, timeout, headers):
            calls.append(payload["items"])
            raise NotifyError("對方回 503")

        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(rows, "https://board.example", poster=poster, sleep=waits.append)
        self.assertFalse(ok)
        self.assertEqual(len(calls), 1 + item_results.MARKER_ATTEMPTS)   # 1 批 + 記號列 3 次
        self.assertTrue(all(c[0]["result_name"] == "ITEM_RESULTS_INCOMPLETE" for c in calls[1:]))
        self.assertEqual(item_results.MARKER_ATTEMPTS, 3)
        self.assertLessEqual(sum(waits), 10.0)
        lines = [m for m in cm.output if "ITEM_RESULTS" in m]
        self.assertEqual(lines, ["WARNING:jet:ITEM_RESULTS post_fail batch=1/1 n=1 why=對方回 503",
                                 "WARNING:jet:ITEM_RESULTS marker_fail tries=3 why=對方回 503"])

    def test_marker_second_try_ok(self):
        calls = []

        def poster(url, payload, timeout, headers):
            calls.append(payload["items"])
            if len(calls) <= 2:
                raise NotifyError("對方回 500")

        with self.assertLogs("jet", level="INFO") as cm:
            item_results.post_item_results([{"item": "a", "status": "fail"}], "https://board.example",
                                           poster=poster, sleep=lambda s: None)
        self.assertEqual(len(calls), 3)
        self.assertFalse(any("marker_fail" in m for m in cm.output))

    def test_empty_not_sent(self):
        calls = []
        self.assertTrue(item_results.post_item_results([], "https://board.example", poster=lambda *a: calls.append(a)))
        self.assertEqual(calls, [])
        self.assertEqual(item_results.item_result_batches([]), [])

    def test_exactly_limit_is_one_post(self):
        rows = [{"item": "a", "status": "fail"}] * item_results.ITEM_RESULTS_BATCH_MAX
        calls = []
        self.assertTrue(item_results.post_item_results(rows, "https://board.example", poster=lambda u, p, t, h: calls.append(len(p["items"]))))
        self.assertEqual(calls, [item_results.ITEM_RESULTS_BATCH_MAX])


class BoardDown(unittest.TestCase):
    """看板整個掛掉（Opus High 12-19 16:25 補裁定第 5 節）：總時限 15 秒、剩下的批不送、記號列只試一次、
    沒送出的紅項＋記號列存待送檔，下一次呼叫先補送。"""

    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.pending = os.path.join(self.t.name, "st", item_results.PENDING_FILE)
        self.now = [0.0]

    def clock(self):
        return self.now[0]

    def reds(self, n, tag="a"):
        return [{"item": f"{tag}{k}", "result_name": f"r{k}", "status": "fail", "source": "bg_gate", "branch": "main",
                 "commit_sha": tag, "created_at": 5} for k in range(n)]

    def down_poster(self, calls):
        def poster(url, payload, timeout, headers):   # 連不上：等滿逾時才失敗（最壞情況）
            calls.append((len(payload["items"]), timeout))
            self.now[0] += timeout
            raise NotifyError("送不出去：timed out")
        return poster

    def pending_rows(self):
        with open(self.pending, encoding="utf-8") as f:
            return [r for rnd in json.load(f)["rounds"] for r in rnd]

    def test_1_board_down_400_reds_returns_within_15s_and_pends_401(self):
        calls = []
        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(self.reds(400), "https://board.example", poster=self.down_poster(calls),
                                                pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
        self.assertFalse(ok)
        self.assertLessEqual(self.now[0], item_results.TOTAL_BUDGET_S)       # 一次呼叫 ≤15 秒
        self.assertEqual(item_results.TOTAL_BUDGET_S, 15.0)
        self.assertEqual([c[0] for c in calls], [40, 1])                      # 第 1 批沒回應→剩下 9 批不送、記號列只試一次
        rows = self.pending_rows()
        self.assertEqual(len(rows), 401)
        self.assertEqual(rows[:400], self.reds(400))
        self.assertEqual(rows[-1]["result_name"], "ITEM_RESULTS_INCOMPLETE")
        self.assertIn("WARNING:jet:ITEM_RESULTS board_down sent=0/10 pending=401", cm.output)
        self.assertFalse(any("post_fail batch=" in m for m in cm.output))

    def test_1b_real_connection_refused_is_fast(self):
        rows = self.reds(400)
        t0 = time.monotonic()
        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(rows, "http://127.0.0.1:9", pending_path=self.pending, sleep=lambda s: None)
        self.assertFalse(ok)
        self.assertLess(time.monotonic() - t0, item_results.TOTAL_BUDGET_S)
        self.assertEqual(len(self.pending_rows()), 401)
        self.assertTrue(any("ITEM_RESULTS board_down sent=0/10 pending=401" in m for m in cm.output), cm.output)

    def test_2_next_call_board_back_sends_pending_first_and_deletes_file(self):
        with self.assertLogs("jet", level="INFO"):
            item_results.post_item_results(self.reds(400), "https://board.example", poster=self.down_poster([]),
                                           pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
        self.assertTrue(os.path.exists(self.pending))
        sent = []
        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(self.reds(3, "b"), "https://board.example",
                                                poster=lambda u, p, t, h: sent.append(p["items"]),
                                                pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
        self.assertTrue(ok)
        flat = [r for b in sent for r in b]
        self.assertEqual(len(flat), 401 + 3)
        self.assertEqual(flat[:400], self.reds(400))                          # 先送待送檔
        self.assertEqual(flat[400]["result_name"], "ITEM_RESULTS_INCOMPLETE")
        self.assertEqual(flat[401:], self.reds(3, "b"))                       # 再送這輪
        self.assertTrue(all(len(b) <= item_results.ITEM_RESULTS_BATCH_MAX for b in sent))
        lines = [m for m in cm.output if "ITEM_RESULTS" in m]
        self.assertEqual(lines, ["INFO:jet:ITEM_RESULTS pending_ok n=401", "INFO:jet:ITEM_RESULTS post_ok batches=1 n=3"])
        self.assertFalse(os.path.exists(self.pending))                        # 送成功才刪

    def test_2b_pending_even_without_new_reds(self):
        with self.assertLogs("jet", level="INFO"):
            item_results.post_item_results(self.reds(2), "https://board.example", poster=self.down_poster([]),
                                           pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
        sent = []
        with self.assertLogs("jet", level="INFO") as cm:
            item_results.post_item_results([{"item": "x", "status": "pass"}], "https://board.example",
                                           poster=lambda u, p, t, h: sent.append(p["items"]), pending_path=self.pending)
        self.assertEqual(sum(len(b) for b in sent), 3)
        self.assertIn("INFO:jet:ITEM_RESULTS pending_ok n=3", cm.output)
        self.assertFalse(os.path.exists(self.pending))

    def test_3_http_4xx_rule_unchanged(self):
        calls = []

        def poster(url, payload, timeout, headers):
            calls.append(len(payload["items"]))
            if len(calls) == 2:
                raise NotifyError("對方回 400")

        with self.assertLogs("jet", level="INFO") as cm:
            ok = item_results.post_item_results(self.reds(103), "https://board.example", poster=poster,
                                                pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
        self.assertFalse(ok)
        self.assertEqual(calls, [40, 40, 23, 1])                              # 其他批照送＋補一筆記號列
        self.assertEqual([m for m in cm.output if "ITEM_RESULTS" in m],
                         ["WARNING:jet:ITEM_RESULTS post_fail batch=2/3 n=40 why=對方回 400"])
        self.assertFalse(os.path.exists(self.pending))                        # 4xx 的批不進待送檔

    def test_keep_only_3_rounds(self):
        for k in range(4):
            with self.assertLogs("jet", level="INFO") as cm:
                item_results.post_item_results(self.reds(2, f"t{k}"), "https://board.example", poster=self.down_poster([]),
                                               pending_path=self.pending, clock=self.clock, sleep=lambda s: None)
            self.now[0] = 0.0
        self.assertIn("WARNING:jet:ITEM_RESULTS pending_drop rounds=1 n=3", cm.output)
        with open(self.pending, encoding="utf-8") as f:
            rounds = json.load(f)["rounds"]
        self.assertEqual([r[0]["commit_sha"] for r in rounds], ["t1", "t2", "t3"])

    def test_http_error_message_shape_from_notify(self):
        """待送判斷靠 notify.post_json 的錯誤字樣：有 HTTP 回應＝「對方回 <碼>」、連不上＝「送不出去：」。"""
        self.assertTrue(item_results._got_http_response(NotifyError("對方回 503")))
        self.assertFalse(item_results._got_http_response(NotifyError("送不出去：timed out")))
        self.assertFalse(item_results._got_http_response(TimeoutError("x")))
        with self.assertRaises(NotifyError) as cm:
            notify.post_json("http://127.0.0.1:9/api/item-results", {"items": []}, 2.0)
        self.assertTrue(str(cm.exception).startswith("送不出去"), str(cm.exception))


class ItemsExecutor(FakeExecutor):
    """在 FakeExecutor 的結果上補逐項清單（真 Executor 從報告讀），fail 項全列、另加一項 pass。"""

    def poll(self, h):
        res = super().poll(h)
        if res is not None and res.status in ("pass", "fail"):
            res.item_results = ([{"item": "job_" + x, "result_name": x, "status": "fail", "dep_key": "dk-" + x} for x in res.failed_items]
                                + [{"item": "job_ok", "result_name": "item_ok", "status": "pass", "dep_key": "dk-ok"}])
        return res


class SchedulerPost(unittest.TestCase):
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

    def go(self, n=30):
        for _ in range(n):
            self.s.tick()

    def test_baseline_rows_sent(self):
        self.mk()
        self.repo.main_red = {"t9"}   # 背景整輪有紅項才送（只送紅項）
        sent = []
        self.s.item_results_poster = lambda url, payload, timeout, headers: sent.append((url, payload))
        self.go(8)
        bg = [row for _, payload in sent for row in payload["items"] if row["source"] == "bg_gate"]
        self.assertTrue(bg, sent)
        self.assertIn("t9", [r["result_name"] for r in bg])
        self.assertIn("job_t9", [r["item"] for r in bg])
        self.assertNotIn("item_ok", [r["result_name"] for r in bg])   # 15:45 裁定只送紅項：pass 列不送

    def test_selftest_500_does_not_change_verdict(self):
        self.mk()
        self.repo.add("a", reds={"t1"})
        calls = []

        def poster(url, payload, timeout, headers):
            calls.append(payload)
            raise NotifyError("對方回 500")

        self.s.item_results_poster = poster
        with self.assertLogs("jet", level="WARNING") as cm:
            self.go(10)
        row = store.get_branch(self.con, "a")
        self.assertEqual(row["state"], "rejected")   # 判定照舊：自測紅被退回
        self.assertIn("t1", row["reject_reason"])
        self.assertTrue(calls)
        self.assertTrue(any("ITEM_RESULTS post_fail batch=" in m and "why=對方回 500" in m for m in cm.output), cm.output)


    def test_board_down_pends_in_state_dir_and_verdict_unchanged(self):
        self.mk()
        self.repo.add("a", reds={"t1"})

        def poster(url, payload, timeout, headers):
            raise NotifyError("送不出去：timed out")

        self.s.item_results_poster = poster
        with self.assertLogs("jet", level="WARNING") as cm:
            self.go(10)
        self.assertEqual(store.get_branch(self.con, "a")["state"], "rejected")   # 判定照舊
        path = os.path.join(self.cfg.state_dir, item_results.PENDING_FILE)
        self.assertTrue(os.path.exists(path))
        self.assertIn("t1", [r["result_name"] for rnd in item_results.load_pending(path) for r in rnd])
        self.assertTrue(any("ITEM_RESULTS board_down" in m for m in cm.output), cm.output)

if __name__ == "__main__":
    unittest.main()
