"""逐項結果送看板：報告解析、列組裝、送出失敗只印一行不擋判定。"""
import json
import os
import re
import tempfile
import unittest
from types import SimpleNamespace

from jet import config, db, executor, item_results, store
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

    def test_job_id_carried_in_all_sources(self):
        # TOOL-JET-ITEMRES-RUNID：三種來源（bg_gate／selftest／bg_extra:<kind>）每列都帶呼叫端給的 job_id；
        # 沒給 job_id 時照舊 None，報告沒有逐項清單的退回列與記號列也帶同一個 job_id。
        res = JobResult("fail", 1, ["t1"], item_results=[
            {"item": "job_t1", "result_name": "t1", "status": "fail", "dep_key": "k1"},
            {"item": "job_t2", "result_name": "t2", "status": "pass", "dep_key": ""},
        ])
        for kind, source in [("baseline", None), ("selftest", None), ("bgextra", "bg_extra:bgnet")]:
            rows = item_results.build_rows(kind, "dev/x", "s1", res, clock=lambda: 10.0, source=source, job_id="4242")
            self.assertTrue(rows)
            self.assertEqual({r["job_id"] for r in rows}, {"4242"}, (kind, source))
        rows = item_results.build_rows("selftest", "dev/x", "s1", JobResult("fail", 1, ["t9"]),
                                       clock=lambda: 10.0, job_id="4242")   # 退回只送紅項那條路
        self.assertEqual([r["job_id"] for r in rows], ["4242"])
        self.assertEqual(item_results.incomplete_marker(rows)["job_id"], "4242")   # 補送記號列帶同一 job_id
        rows = item_results.build_rows("baseline", None, "m0", res, clock=lambda: 10.0)   # 沒帶 job_id 照舊 None
        self.assertEqual({r["job_id"] for r in rows}, {None})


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
        self.assertTrue(self.s._item_sender.wait_idle(10))   # 16:45 起背景執行緒送：等送完再看
        bg = [row for _, payload in sent for row in payload["items"] if row["source"] == "bg_gate"]
        self.assertTrue(bg, sent)
        self.assertIn("t9", [r["result_name"] for r in bg])
        self.assertIn("job_t9", [r["item"] for r in bg])
        self.assertNotIn("item_ok", [r["result_name"] for r in bg])   # 15:45 裁定只送紅項：pass 列不送
        self.assertTrue(all(r["job_id"] for r in bg), bg)   # TOOL-JET-ITEMRES-RUNID：看板列帶得到這一跑編號
        for jid in {r["job_id"] for r in bg}:   # 且對得回 state/runs/<job_id>/ 那個夾
            self.assertTrue(os.path.isdir(os.path.join(self.t.name, "st", "runs", jid)), jid)

    def test_post_item_results_sends_run_id_as_job_id(self):
        # TOOL-JET-ITEMRES-RUNID：_post_item_results 把 j.run_id 字串化當 job_id 送出（跟 state/runs/<編號>/ 夾名同值），
        # selftest／bg_gate／bg_extra 三路徑都走這一支（_collect 與 _on_bg_extra 都呼叫它）。
        self.mk()
        sent = []
        self.s.item_results_poster = lambda url, payload, timeout, headers: sent.append((url, payload))
        res = JobResult("fail", 1, ["t1"], item_results=[
            {"item": "job_t1", "result_name": "t1", "status": "fail", "dep_key": ""}])
        for kind, source, run_id in [("selftest", None, 777), ("baseline", None, 778), ("bgextra", "bg_extra:bgnet", 779)]:
            j = SimpleNamespace(kind=kind, branch="dev/x", head_sha="s1", run_id=run_id)
            self.s._post_item_results(j, res, source=source)
        self.assertTrue(self.s._item_sender.wait_idle(10))
        rows = [row for _, payload in sent for row in payload["items"]]
        self.assertEqual({r["source"]: r["job_id"] for r in rows},
                         {"selftest": "777", "bg_gate": "778", "bg_extra:bgnet": "779"})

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
            self.assertTrue(self.s._item_sender.wait_idle(30))   # 16:45 起背景執行緒送：等送完（含記號列重試）再看
        row = store.get_branch(self.con, "a")
        self.assertEqual(row["state"], "rejected")   # 判定照舊：自測紅被退回
        self.assertIn("t1", row["reject_reason"])
        self.assertTrue(calls)
        self.assertTrue(any("ITEM_RESULTS post_fail batch=" in m and "why=對方回 500" in m for m in cm.output), cm.output)


if __name__ == "__main__":
    unittest.main()
