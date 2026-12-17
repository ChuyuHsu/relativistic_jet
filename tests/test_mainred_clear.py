"""main 紅標記清除重播：同一項在現 main 頭連續重跑兩次全過就清掉該項標記並記一行；
紅第一次出現時的候選提交全是只改文件的，跳過二分、不排探測。

背景：以前 main_red 只在 main 換版或被人 ack 時失效，紅項在現 main 上重跑多次全過也清不掉，
批次一直被擋；候選名單裡只動文件的提交也會被排進二分探測，白占核。
"""
import json
import unittest
from types import SimpleNamespace as NS

from jet import store
from jet.states import Event
from tests.test_scheduler import Base


class MainRedClearTest(Base):
    def _declare(self, s, items):
        s.main = getattr(s, "main", "") or s.repo.main_sha()
        s._declare_main_red(set(items), "trigger")
        mr = s._main_red()
        self.assertIsNotNone(mr)
        self.assertEqual(sorted(mr["items"]), sorted(items))
        return mr["main"]

    def _baseline(self, s, sha, rid, failed=()):
        j = NS(run_id=rid, head_sha=sha, kind="baseline")
        res = NS(status="fail" if failed else "pass", failed_items=list(failed))
        s._on_baseline(j, res)

    def _cleared_events(self, item=None):
        rows = []
        for r in self.con.execute("SELECT detail FROM events WHERE kind='main_red_cleared' ORDER BY id"):
            try:
                rows.append(json.loads(r[0]) if r[0] else {})
            except ValueError:
                rows.append({"detail": r[0] or ""})
        if item is not None:
            rows = [d for d in rows if item in (d.get("detail") or "")]
        return rows

    def test_two_passes_on_current_main_clear_the_item(self):
        """第一遍過不清，第二遍過清掉（一行 log 寫明哪項、哪兩張單）；清掉後批次不再被這項擋。"""
        s = self.mk(workflow={"mode": "direct_merge"}, policy={"require_approval": False})
        main = self._declare(s, {"X"})
        self._baseline(s, main, 101)
        self.assertIsNotNone(s._main_red())                       # 一遍還不夠
        self.assertEqual(self._cleared_events(), [])
        self._baseline(s, main, 102)
        self.assertIsNone(s._main_red())                           # 兩遍全過：標記清掉
        ev = self._cleared_events("X")
        self.assertEqual(len(ev), 1)
        self.assertIn("101", ev[0]["detail"])
        self.assertIn("102", ev[0]["detail"])

    def test_clear_is_per_item(self):
        """只清真的連續兩遍過的項：另一項還紅就留著、還擋。"""
        s = self.mk(workflow={"mode": "direct_merge"}, policy={"require_approval": False})
        main = self._declare(s, {"X", "Y"})
        self._baseline(s, main, 201, failed=["Y"])                 # X 過一遍、Y 還紅
        self._baseline(s, main, 202)                               # X 兩遍 → 清；Y 一遍 → 留
        mr = s._main_red()
        self.assertIsNotNone(mr)
        self.assertEqual(mr["items"], ["Y"])
        self._baseline(s, main, 203)
        self.assertIsNone(s._main_red())

    def test_a_failure_resets_the_streak(self):
        """中間紅一次歸零：過、紅、過還不清，要再過一次才清。"""
        s = self.mk(workflow={"mode": "direct_merge"}, policy={"require_approval": False})
        main = self._declare(s, {"X"})
        self._baseline(s, main, 301)
        self._baseline(s, main, 302, failed=["X"])
        self._baseline(s, main, 303)
        self.assertIsNotNone(s._main_red())
        self._baseline(s, main, 304)
        self.assertIsNone(s._main_red())
        ev = self._cleared_events("X")
        self.assertEqual(len(ev), 1)
        self.assertIn("303", ev[0]["detail"])
        self.assertIn("304", ev[0]["detail"])
        self.assertNotIn("301", ev[0]["detail"])                   # 歸零前那遍不算

    def test_passes_on_another_sha_do_not_count(self):
        """在別的提交上過不算數（只認現 main 頭），換版後要重新兩遍。"""
        s = self.mk(workflow={"mode": "direct_merge"}, policy={"require_approval": False})
        main = self._declare(s, {"X"})
        self._baseline(s, "some-other-sha", 401)
        self._baseline(s, "some-other-sha", 402)
        self.assertIsNotNone(s._main_red())
        self._baseline(s, main, 403)
        self.assertIsNotNone(s._main_red())
        self._baseline(s, main, 404)
        self.assertIsNone(s._main_red())

    def _recheck_pass(self, s, name, rid):
        """一張卡的紅項 X 在乾淨 main 上單獨重跑通過（複驗單）。"""
        self.repo.add(name)
        s.tick()
        row = store.get_branch(self.con, name)
        if row["state"] == "pending":
            store.apply_event(self.con, name, Event.SELFTEST_START)
        row = store.get_branch(self.con, name)
        s._rc[name] = {"new_red": {"X"}, "approved": (row["approved_sha"], row["retest"])}
        s._on_recheck(NS(branch=name, run_id=rid), NS(status="pass", failed_items=[]))

    def test_two_recheck_passes_on_main_clear_the_item(self):
        """複驗（只跑紅項、在乾淨 main 上）過兩張也清標記：改前標記永遠留著擋批次。"""
        s = self.mk(policy={"require_approval": False})
        main = self._declare(s, {"X"})
        self.assertEqual(main, s.main)
        self._recheck_pass(s, "a", 501)
        self.assertIsNotNone(s._main_red())
        self._recheck_pass(s, "b", 502)
        self.assertIsNone(s._main_red())
        ev = self._cleared_events("X")
        self.assertEqual(len(ev), 1)
        self.assertIn("501", ev[0]["detail"])
        self.assertIn("502", ev[0]["detail"])


class BisectDocsReplayTest(Base):
    """重播：上次全綠到這次紅之間 12 個提交、11 個只動文件。"""

    def _setup(self, code_at=None):
        s = self.mk(workflow={"mode": "direct_merge"}, policy={"require_approval": False})
        cands = [f"c{i}" for i in range(12)]
        s.repo.commits_between = lambda a, b: list(cands)
        files = {c: (["src/x.py"] if c == code_at else ["docs/note.md", "README.md"]) for c in cands}
        s.repo.commit_files = lambda c: list(files[c])
        s._known_red = lambda layer, sha: set()
        store.set_meta(self.con, "loop_green", "gold")
        return s, cands

    def test_all_docs_candidates_schedule_no_bisect(self):
        """候選全是只動文件的：不排二分（二分狀態是空的），只記紅、等下輪重測。"""
        s, cands = self._setup(code_at=None)
        s._loop_result("redmain", NS(status="fail", failed_items=["t1"]), {})
        self.assertEqual(store.get_meta(self.con, "loop_bisect"), "")
        ev = self.con.execute("SELECT detail FROM events WHERE kind='loop_red' ORDER BY id DESC LIMIT 1").fetchone()
        self.assertIsNotNone(ev)
        self.assertIn("跳過二分", json.loads(ev[0])["detail"])

    def test_bisect_candidates_exclude_docs_commits(self):
        """11 個文件提交 + 1 個程式提交：候選只剩程式的那個，文件提交不進二分。"""
        s, cands = self._setup(code_at="c5")
        s._loop_result("redmain", NS(status="fail", failed_items=["t1"]), {})
        st = json.loads(store.get_meta(self.con, "loop_bisect"))
        self.assertEqual(st["cands"], ["c5"])

    def test_existing_bisect_state_with_only_docs_is_dropped_without_probes(self):
        """已存的二分狀態裡候選全是文件提交（舊版排的）：_loop_step 直接丟掉，不開探測、不占核。"""
        s, cands = self._setup(code_at="c5")
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["t1"], "cands": cands[:4], "lo": -1, "hi": 3, "phase": "bisect", "queue": [], "red_sha": "redmain"}))
        s._loop_step()
        self.assertEqual(store.get_meta(self.con, "loop_bisect"), "")
        self.assertEqual([j for j in s.jobs.values() if j.kind == "loopprobe"], [])
        ev = self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_bisect_docs_dropped'").fetchone()[0]
        self.assertEqual(ev, 1)


if __name__ == "__main__":
    unittest.main()
