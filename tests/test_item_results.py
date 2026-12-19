"""逐項結果送看板：報告解析、列組裝、送出失敗只印一行不擋判定。"""
import json
import os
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

            rows = [{"item": "a", "status": "pass"}]
            self.assertTrue(item_results.post_item_results(rows, "https://board.example/", tf, poster=poster))
            self.assertEqual(seen["url"], "https://board.example/api/item-results")
            self.assertEqual(seen["payload"], {"items": rows})
            self.assertEqual(seen["headers"], {"Authorization": "Bearer secret-token"})

    def test_500_prints_one_line_and_returns_false(self):
        def poster(url, payload, timeout, headers):
            raise NotifyError("對方回 500")

        with self.assertLogs("jet", level="WARNING") as cm:
            ok = item_results.post_item_results([{"item": "a"}, {"item": "b"}], "https://board.example", poster=poster)
        self.assertFalse(ok)
        lines = [m for m in cm.output if "ITEM_RESULTS post_fail" in m]
        self.assertEqual(len(lines), 1)
        self.assertIn("ITEM_RESULTS post_fail n=2 why=對方回 500", lines[0])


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
        sent = []
        self.s.item_results_poster = lambda url, payload, timeout, headers: sent.append((url, payload))
        self.go(8)
        bg = [row for _, payload in sent for row in payload["items"] if row["source"] == "bg_gate"]
        self.assertTrue(bg, sent)
        self.assertIn("item_ok", [r["result_name"] for r in bg])
        self.assertIn("job_ok", [r["item"] for r in bg])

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
        self.assertTrue(any("ITEM_RESULTS post_fail n=" in m and "why=對方回 500" in m for m in cm.output), cm.output)


if __name__ == "__main__":
    unittest.main()
