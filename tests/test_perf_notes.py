"""TOOL-JET-PERF-NOTES：baseline 的 loop_perf 摘要附白名單 NOTE 行（perf.notes）。

三案各印一行 PN_TEST case=<名> ok=<0|1>：
- jet_notes_sent：設定 perf.note_prefixes 後，摘要帶 notes（前綴過濾、item 對到前面最近的 RESULT 項目名）。
- jet_no_prefix_same：沒設定前綴時摘要不帶 notes 欄（行為跟沒這功能一樣），且收行函式回 []。
- jet_caps：note_max 筆數上限（設定值與預設 40）、每行截 200 字；壞設定被拒絕。
"""
import json
import os
from types import SimpleNamespace as NS

from jet import config, executor
from tests.test_scheduler import Base

LOG = ("RESULT PASS x_item_seg3 secs=310\n"
       "NOTE demo_cost seg=3 sec=310.2 spawn=78\n"
       "NOTE raw_kept /tmp/x bytes=12\n"
       "RESULT PASS x_other secs=1\n"
       "NOTE demo_cost seg=2 sec=446.2 spawn=98\n")


class PerfNotesTest(Base):
    def _emit(self, log_text, perf_cfg=None, kind="baseline"):
        over = {"workflow": {"mode": "direct_merge"}}
        if perf_cfg is not None:
            over["perf"] = perf_cfg
        s = self.mk(**over)
        self.log_path = os.path.join(self.t.name, "all.log")
        with open(self.log_path, "w", encoding="utf-8") as f:
            f.write(log_text)
        self.con.execute(
            "INSERT INTO runs(id,kind,status,started_at,finished_at,workdir,cores,timeout_s,units,layer,commit_sha,log_path) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (900, kind, "pass", 100, 170, "x", "1", 1, 2, "gate", "m1", self.log_path))
        j = NS(run_id=900, kind=kind, workdir=self.t.name, head_sha="m1", units=2, cores=[1, 2])
        s._record_loop_run(j, NS(status="pass", cpu_s=84.0, duration_s=70.0))
        ev = self.con.execute("SELECT detail FROM events WHERE kind='loop_perf'").fetchone()
        return json.loads(ev[0])["perf"]

    def _pn(self, name, fn):
        try:
            fn()
        except Exception:
            print(f"PN_TEST case={name} ok=0", flush=True)
            raise
        print(f"PN_TEST case={name} ok=1", flush=True)

    def test_jet_notes_sent(self):
        def go():
            perf = self._emit(LOG, {"note_prefixes": ["NOTE demo_cost"]})
            self.assertEqual(perf["kind"], "baseline")
            self.assertEqual(perf["notes"], [
                {"item": "x_item_seg3", "line": "NOTE demo_cost seg=3 sec=310.2 spawn=78"},
                {"item": "x_other", "line": "NOTE demo_cost seg=2 sec=446.2 spawn=98"}])
        self._pn("jet_notes_sent", go)

    def test_jet_no_prefix_same(self):
        def go():
            perf = self._emit(LOG)
            self.assertNotIn("notes", perf)   # 沒設定：整欄都不帶，行為跟以前一樣
            self.assertEqual(set(perf), {"kind", "result", "wall_s", "cores", "cpu_util", "items", "top", "metrics"})
            self.assertEqual(executor.perf_notes_from_log(self.log_path, [], 40), [])
            self.assertEqual(executor.perf_notes_from_log(self.log_path, ["NOTE demo_cost"], 0), [])
            self.assertEqual(executor.perf_notes_from_log(self.log_path + ".missing", ["NOTE demo_cost"], 40), [])
        self._pn("jet_no_prefix_same", go)

    def test_jet_caps(self):
        def go():
            long_line = "NOTE demo_cost seg=2 sec=1.0 spawn=1 " + "x" * 300
            log = "".join(f"RESULT PASS item{i} secs=1\n{long_line}\n" for i in range(5))
            perf = self._emit(log, {"note_prefixes": ["NOTE demo_cost"], "note_max": 2})
            self.assertEqual(len(perf["notes"]), 2)
            self.assertTrue(all(len(n["line"]) == 200 for n in perf["notes"]))
            self.assertEqual([n["item"] for n in perf["notes"]], ["item0", "item1"])
            many = executor.perf_notes_from_log(self.log_path, ["NOTE demo_cost"])   # 預設上限 40
            self.assertEqual(len(many), 5)   # 上面的 log 只有 5 行（設定上限 2 是摘要那邊截的，收行函式直呼吃預設）
            with open(self.log_path, "w", encoding="utf-8") as f:
                f.write("".join(f"NOTE demo_cost seg=2 sec=1 spawn={i}\n" for i in range(45)))
            self.assertEqual(len(executor.perf_notes_from_log(self.log_path, ["NOTE demo_cost"])), 40)
            base = {"git": {"remote": "x"}, "cores": {"pool": "0-3"}, "commands": {"test": ["t"]}}
            for bad in ({"note_prefixes": "NOTE demo_cost"}, {"note_prefixes": [""]}, {"note_max": -1}, {"note_max": 1.5}):
                with self.assertRaises(config.ConfigError):
                    config.parse({**base, "perf": bad})
        self._pn("jet_caps", go)
