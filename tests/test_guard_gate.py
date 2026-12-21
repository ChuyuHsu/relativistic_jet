"""護欄檔閘門（jet/sched_guard.py）：分支頭一動就問分類指令，結果發 card_class；只標示，不改狀態。"""
import json
import os
import stat
import sys
import tempfile
import unittest

from jet import notify, store
from tests.test_cardflow import CF

GUARD_FILE = "tests/perf_budget.json"


def fake_runner(files, base, head):
    """假分類：改到 tests/perf_budget.json＝護欄卡；改到 boom＝分類壞掉。"""
    if "boom" in files:
        return {"guard_error": "壞了"}
    hit = [f for f in files if f == GUARD_FILE]
    return {"kind": "tool" if hit else "general", "guard": bool(hit),
            "guard_files": [{"path": f, "group": "基準與門檻", "why": "改了"} for f in hit],
            "thresholds": ["tests/perf_budget.json：seg2.fps_min 30→20"] if hit else [], "guard_count": len(hit)}


class GuardGate(CF):
    def mk_guard(self, mode="mark", **kw):
        s = self.mk(policy={"guard_gate": mode}, commands={"test": ["t"], "classify": ["c", "{files}"]}, **kw)
        s.guard_runner = fake_runner
        s._is_docs = lambda files: False
        return s

    def cls(self, branch=None):
        return [json.loads(e["detail"]) for e in self.events("card_class", branch)]

    def obs(self):
        return json.loads(store.get_meta(self.con, "obs_guard_cards", "{}"))

    def test_off_by_default_emits_nothing(self):
        s = self.mk(commands={"test": ["t"], "classify": ["c", "{files}"]})
        s.guard_runner = fake_runner
        s._is_docs = lambda files: False
        self.repo.add("a", files=[GUARD_FILE]); self.ent("a")
        self.tick(3)
        self.assertFalse(self.events("card_class"))
        self.assertEqual(self.obs(), {})

    def test_threshold_card_is_marked_guard_with_before_after(self):
        """目的：一張故意改門檻的假卡要被標成護欄卡，帶檔名與前後值。"""
        self.mk_guard()
        self.repo.add("a", files=["game/x.gd", GUARD_FILE]); self.ent("a")
        self.tick(2)
        before = self.state("a")
        self.tick(3)
        ev = self.cls("a")
        self.assertEqual(len(ev), 1)                               # 同一個頭只發一次
        self.assertIs(ev[0]["guard"], True)
        self.assertEqual(ev[0]["files"][0]["path"], GUARD_FILE)
        self.assertIn("30→20", ev[0]["thresholds"][0])
        self.assertEqual(self.state("a"), before)                  # 只標示：不改狀態
        self.assertIn("a", self.obs()["branches"])

    def test_plain_card_is_marked_not_guard(self):
        self.mk_guard()
        self.repo.add("a", files=["game/x.gd"]); self.ent("a")
        self.tick(3)
        ev = self.cls("a")
        self.assertEqual(len(ev), 1)
        self.assertIs(ev[0]["guard"], False)
        self.assertEqual(ev[0]["kind"], "general")
        self.assertEqual(self.obs()["branches"], {})

    def test_new_head_is_asked_again(self):
        self.mk_guard()
        self.repo.add("a", files=["game/x.gd"]); self.ent("a")
        self.tick(2)
        self.repo.push_new("a")
        self.repo.branches["a"]["files"] = ["game/x.gd", GUARD_FILE]   # 新頭多改了門檻
        self.tick(2)
        ev = self.cls("a")
        self.assertEqual([e["guard"] for e in ev], [False, True])

    def test_classifier_failure_is_unknown_not_clean(self):
        """沒量到不算過：分類壞掉時 guard 是 None，不能當成「沒碰護欄檔」。"""
        self.mk_guard()
        self.repo.add("a", files=["boom"]); self.ent("a")
        self.tick(3)
        ev = self.cls("a")
        self.assertEqual(len(ev), 1)
        self.assertIsNone(ev[0]["guard"])
        self.assertIn("a", self.obs()["branches"])

    def test_approved_card_still_merges_in_mark_mode(self):
        self.mk_guard()
        self.repo.add("a", files=[GUARD_FILE]); self.appr("a")
        self.go(until=lambda: self.state("a") == "merged")
        self.assertIs(self.cls("a")[0]["guard"], True)

    def test_list_change_on_main_asks_everyone_again(self):
        self.mk_guard()
        self.repo.add("a", files=["game/x.gd"]); self.ent("a")
        self.repo.add("b", files=["tools/jet/guard_files.json"]); self.appr("b")
        self.tick(2)
        self.assertEqual(len(self.cls("a")), 1)
        self.go(until=lambda: self.state("b") == "merged")           # 清單那張卡合進主線
        self.repo.main_files[self.repo.main] = ["tools/jet/guard_files.json"]
        store.set_meta(self.con, "gd_main", "舊的主線")                # 假 repo 不記合入改了哪些檔：直接重演「主線動了」
        self.tick(2)
        self.assertEqual(len(self.cls("a")), 2)                       # a 被重問一次

    def test_payload_carries_structured_fields(self):
        self.mk_guard()
        self.repo.add("a", files=[GUARD_FILE]); self.ent("a")
        self.tick(2)
        p = notify._enrich(self.con, self.events("card_class", "a")[0])
        self.assertIs(p["guard"], True)
        self.assertEqual(p["card_kind"], "tool")
        self.assertEqual(p["files"][0]["path"], GUARD_FILE)
        self.assertEqual(p["commit"], self.sha("a"))

    def test_real_command_gets_base_and_head(self):
        """真的跑一次分類指令（假腳本）：確認多帶了 --base/--head，回來的 JSON 被照收。"""
        s = self.mk_guard()
        s.guard_runner = None
        d = tempfile.mkdtemp()
        script = os.path.join(d, "cls.py")
        with open(script, "w") as f:
            f.write("import json,sys\na=sys.argv\nprint(json.dumps({'verdict':'test','kind':'tool','guard':'--base' in a and '--head' in a,"
                    "'guard_files':[{'path':a[a.index('--head')+1],'group':'g','why':'w'}],'thresholds':[],'guard_count':1}))\n")
        s.cfg.classify_cmd = [sys.executable, script, "{files}"]
        s._classify_dir = lambda: d
        self.repo.add("a", files=["x"]); self.ent("a")
        self.tick(2)
        ev = self.cls("a")
        self.assertIs(ev[0]["guard"], True)
        self.assertEqual(ev[0]["files"][0]["path"], self.sha("a"))


if __name__ == "__main__":
    unittest.main()
