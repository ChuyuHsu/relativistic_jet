"""照 tree 沿用已全綠結果：五個樣本＋部分沿用＋開關關閉＋記錄來源。

樣本（規格驗收 a）：1 同 tree 整批沿用 0 派工；2 只差文件（管制清單外）沿用；
3 差分進管制路徑不沿用；4 同 tree 同項目曾紅過該項目不沿用；5 合入後背景整輪
tree 相同不重跑已綠項。管制清單在模擬器用設定給的 ["src/"]，機制與生產設定相同。
每樣本印一行 REUSE_TEST …，launched＝實際派工數、reused＝整批沿用（1/0）。
"""
import json
import os
import unittest

from jet import reuse, store
from tests.fakes import FakeExecutor
from tests.test_scheduler import Base

TREE_OLD = "123456789abcdef0"
TREE_NEW = "987654321abcdef0"
ITEMS = ["i1", "i2", "i3"]
GATE_ITEMS = ["i1", "i2", "i3", "i4"]


class ReportExecutor(FakeExecutor):
    """會寫報告檔的假執行器：讓排程器的沿用記錄讀得到項目清單（真執行器跑完也會寫 report.json）。"""

    def adopt(self, job, pgid, remaining_s, elapsed_s=0.0):
        h = type("H", (), {})()
        h.job, h.left, h.pgid, h.proc = job, 0, pgid, None    # 接管來的 handle 沒有子行程
        return h

    def poll(self, h):
        res = super().poll(h)
        if res is not None and getattr(h.job, "report_path", None):
            universe = GATE_ITEMS if h.job.layer == "gate" else ITEMS
            failed = set(res.failed_items or [])
            if res.status == "timeout":
                items = [{"id": i, "status": "timeout"} for i in universe]
            else:
                items = [{"id": i, "status": "fail" if i in failed else "pass"} for i in universe]
            os.makedirs(os.path.dirname(h.job.report_path), exist_ok=True)
            with open(h.job.report_path, "w", encoding="utf-8") as f:
                json.dump({"items": items}, f)
        return res


class ReuseBase(Base):
    def mk_reuse(self, enabled=True, deny=("src/",), loop=False, rerun_until=0, shadow=False):
        self.mk(workflow={"mode": "direct_merge", "loop": {"enabled": loop, "rerun_green_until": rerun_until}},
                reuse={"enabled": enabled, "shadow": shadow, "deny_prefixes": list(deny)})
        self.ex = ReportExecutor(self.repo, 0)
        self.s.executor = self.ex
        self.tver = self.s._reuse_tver("m0>a", 1, 600)
        self.tver_gate = self.s._reuse_tver("mX", 1, 3600)
        self.cmd = reuse.expanded_cmd(self.cfg, "selftest", 1)
        self.cmd_gate = reuse.expanded_cmd(self.cfg, "gate", 1)
        self.rs = reuse.DbReuseStore(self.con)

    def seed_set(self, layer, tree, items, commit="oldstack", diff=("src/a.py",), run_id=7, bad=(), skip=()):
        tv = self.tver_gate if layer == "gate" else self.tver
        cm = self.cmd_gate if layer == "gate" else self.cmd
        for i in items:
            if i in bad:
                self.rs.record_bad(tree, i, tv, cmd=cm, run_id=run_id, source=f"run {run_id}", commit_sha=commit)
            elif i not in skip:
                self.rs.record_pass(tree, i, tv, cmd=cm, run_id=run_id, source=f"run {run_id}", commit_sha=commit)
        self.rs.record_item_set(layer, tree, commit, "m0", tv, list(items), list(diff),
                                "pass", cmd=cm, complete=True, run_id=run_id, source=f"run {run_id}")

    def launch_self(self):
        return [j for j in self.ex.started if j.layer == "selftest"]

    def reuse_events(self, branch=None):
        q = "SELECT detail FROM events WHERE kind='reuse'"
        rows = self.con.execute(q + (" AND branch=?" if branch else ""), (branch,) if branch else ()).fetchall()
        return [r["detail"] for r in rows]

    def setup_branch(self, tree):
        self.repo.add("a", files=["src/a.py"])
        self.repo.trees[f"{self.repo.main}>a"] = tree
        self.s.tick()
        self.approve_all("a")


class Samples(ReuseBase):
    def test_sample1_exact_tree_reuse_zero_launch(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        ev = self.reuse_events("a")
        ok_line = any("沿用 run 7＠tree " + TREE_OLD[:9] in e for e in ev)
        print(f"REUSE_TEST sample1_exact launched={launched} reused={int(launched == 0)} items={len(ITEMS)} "
              f"沿用 run 7＠tree {TREE_OLD[:9]}")
        self.assertEqual(launched, 0)
        self.assertTrue(ok_line, ev)

    def test_sample2_docs_only_equivalent(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.between[("oldstack", "m0>a")] = ["README.md"]
        self.setup_branch(TREE_NEW)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST sample2_docs launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 0)

    def test_sample3_denied_path_not_reused(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.between[("oldstack", "m0>a")] = ["src/b.py"]
        self.setup_branch(TREE_NEW)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST sample3_block launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 1)
        self.assertEqual(self.reuse_events("a"), [])

    def test_sample4_poisoned_item_reruns(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS, bad=("i2",))
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        jobs = self.launch_self()
        only = jobs[0].only if jobs else None
        print(f"REUSE_TEST sample4_poison launched={len(jobs)} reused=0 poison_reused=0 only_items={only}")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(only, "i2")

    def test_partial_only_remaining(self):
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS, skip=("i3",))
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        jobs = self.launch_self()
        only = jobs[0].only if jobs else None
        print(f"REUSE_TEST partial launched={len(jobs)} only_items={only} reused_items=2")
        self.assertEqual(only, "i3")

    def test_switch_off_always_runs(self):
        self.mk_reuse(enabled=False)
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST switch_off launched={launched} reused={int(launched == 0)}")
        self.assertEqual(launched, 1)

    def test_record_from_real_run(self):
        """實跑一輪（會寫報告）之後，該 tree 的項目應進沿用庫、項目集合被記下來。"""
        self.mk_reuse()
        self.repo.add("a", files=["src/a.py"])
        self.s.tick()
        self.approve_all("a")
        self.go(until=lambda: self.state("a") == "merged")
        tree = self.repo.tree_hash_of("m0>a")
        self.assertTrue(self.rs.lookup(tree, "i1", self.tver, cmd=self.cmd))
        sets = self.rs.item_sets("selftest", self.tver, status="pass")
        self.assertTrue(sets and sets[0]["items"] == ITEMS and sets[0]["complete"] == 1, sets)
        print(f"REUSE_TEST record_ok tree_items={len(sets[0]['items'])}")

    def test_sample5_loop_reuse_no_launch(self):
        self.mk_reuse(loop=True)
        self.repo.main = "mX"
        self.repo.trees["mX"] = TREE_OLD
        for i in GATE_ITEMS:
            self.rs.record_pass(TREE_OLD, i, self.tver_gate, cmd=self.cmd_gate, run_id=9, source="run 9", commit_sha="oldmain")
        self.rs.record_item_set("gate", TREE_OLD, "oldmain", "oldmain", self.tver_gate, GATE_ITEMS, [],
                                "pass", cmd=self.cmd_gate, complete=True, run_id=9, source="run 9")
        for _ in range(6):
            self.s.tick()
        launched = len([j for j in self.ex.started if j.layer == "gate"])
        rows = self.con.execute("SELECT detail FROM events WHERE kind='loop_green'").fetchall()
        detail = rows[-1]["detail"] if rows else ""
        ok_meta = store.get_meta(self.con, "loop_green") == "mX"
        print(f"REUSE_TEST sample5_loop launched={launched} reused_items={len(GATE_ITEMS) if launched == 0 else 0} "
              f"tree={TREE_OLD[:9]}")
        self.assertEqual(launched, 0)
        self.assertTrue(ok_meta)
        self.assertIn(TREE_OLD[:9], detail)
        self.assertIn("沿用 run 9＠tree " + TREE_OLD[:9], detail)



    def test_probe_partial_subset_not_candidate(self):
        """探針 P1：部分跑的子集合不准變候選宇宙；i1 被毒化後必須實跑 i1，不能合成綠。"""
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.rs.record_item_set("selftest", TREE_OLD, "partialcommit", "m0", self.tver, ["i2"],
                                ["src/a.py"], "pass", cmd=self.cmd, complete=False, run_id=5, source="run 5")
        self.rs.record_bad(TREE_OLD, "i1", self.tver, cmd=self.cmd, run_id=9, source="run 9", commit_sha="other")
        dec = reuse.plan_reuse(self.rs, self.repo, self.cfg, "selftest", "m0>a", TREE_OLD,
                               ["src/a.py"], self.tver, cmd=self.cmd)
        print(f"REUSE_TEST probe_partial candidate_items={','.join(dec['set']['items'])} remaining={','.join(dec['remaining'])} synth=0")
        self.assertEqual(dec["set"]["items"], ITEMS)
        self.assertEqual(dec["remaining"], ["i1"])
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        jobs = self.launch_self()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0].only, "i1")

    def test_record_partial_run_not_candidate(self):
        """記錄端：recheck（only=i2）那種部分跑 pass 不記候選、不記 pass。"""
        from types import SimpleNamespace
        from jet.executor import JobResult
        self.mk_reuse()
        rep = os.path.join(self.t.name, "report_partial.json")
        with open(rep, "w", encoding="utf-8") as f:
            json.dump({"items": [{"id": "i2", "status": "pass"}]}, f)
        cur = self.con.execute(
            "INSERT INTO runs(kind,branch,layer,commit_sha,base_sha,status,report_path,timeout_s,units,started_at)"
            " VALUES('recheck','a','selftest','m0>a','m0','running',?,600,1,1000)", (rep,))
        job = SimpleNamespace(run_id=cur.lastrowid, head_sha="a-1", kind="recheck", units=1,
                              handle=SimpleNamespace(job=SimpleNamespace(only="i2")))
        self.s._record_reuse(job, JobResult("pass", 0, []))
        print("REUSE_TEST record_partial_skip ok=1")
        self.assertEqual(self.rs.item_sets("selftest", self.tver), [])
        self.assertIsNone(self.rs.lookup(self.repo.tree_hash_of("m0>a"), "i2", self.tver, cmd=self.cmd))

    def test_toolsjet_not_doc(self):
        """白名單補樣本：只差 tools/jet/run_tests.py 不算文件，照舊實跑。"""
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.between[("oldstack", "m0>a")] = ["tools/jet/run_tests.py"]
        self.setup_branch(TREE_NEW)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        print(f"REUSE_TEST toolsjet_block launched={launched} reused=0")
        self.assertEqual(launched, 1)

    def test_loop_rerun_rounds_real(self):
        """湊連續綠輪（rerun_green_until=3）：合成綠不計數、後續輪次一律實跑。"""
        self.mk_reuse(loop=True, rerun_until=3)
        self.repo.main = "mX"
        self.repo.trees["mX"] = TREE_OLD
        for i in GATE_ITEMS:
            self.rs.record_pass(TREE_OLD, i, self.tver_gate, cmd=self.cmd_gate, run_id=9, source="run 9", commit_sha="oldmain")
        self.rs.record_item_set("gate", TREE_OLD, "oldmain", "oldmain", self.tver_gate, GATE_ITEMS, [],
                                "pass", cmd=self.cmd_gate, complete=True, run_id=9, source="run 9")
        for _ in range(12):
            self.s.tick()
        launched = len([j for j in self.ex.started if j.layer == "gate"])
        streak = store.get_meta(self.con, "loop_streak")
        print(f"REUSE_TEST loop_rerun_real launched={launched} streak_after={streak}")
        self.assertGreaterEqual(launched, 1)

    def test_bisect_rounds_real(self):
        """main 紅二分中：探測照常實跑，不走合成綠。"""
        self.mk_reuse(loop=True)
        self.repo.main = "mX"
        self.repo.trees["mX"] = TREE_OLD
        for i in GATE_ITEMS:
            self.rs.record_pass(TREE_OLD, i, self.tver_gate, cmd=self.cmd_gate, run_id=9, source="run 9", commit_sha="oldmain")
        self.rs.record_item_set("gate", TREE_OLD, "oldmain", "oldmain", self.tver_gate, GATE_ITEMS, [],
                                "pass", cmd=self.cmd_gate, complete=True, run_id=9, source="run 9")
        store.set_meta(self.con, "loop_bisect", json.dumps(
            {"items": ["i1"], "cands": ["c1", "c2"], "lo": -1, "hi": 1, "phase": "bisect",
             "queue": ["c2"], "red_sha": "mX"}))
        self.s.tick()
        kinds = [j.kind for j in self.s.jobs.values()]
        tested = store.get_meta(self.con, "loop_tested")
        print(f"REUSE_TEST bisect_real launched={len(kinds)} synth=0")
        self.assertIn("loopprobe", kinds)
        self.assertNotEqual(tested, "mX")


    def test_adopted_partial_not_candidate(self):
        """審查接管探針：真 _adopt_runs 接管的 partial run（only 遺失）不寫候選，毒化項照跑。"""
        from jet.executor import Job, JobResult, exit_path_for
        from jet.states import Event
        self.mk_reuse()
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.add("a", files=["src/a.py"])
        self.repo.trees["m0>a"] = TREE_OLD
        self.s._scan()
        store.apply_event(self.con, "a", Event.SELFTEST_START)
        wt = os.path.join(self.t.name, "wt_adopt")
        os.makedirs(wt, exist_ok=True)
        rep = os.path.join(self.t.name, "rep_adopted.json")
        with open(rep, "w", encoding="utf-8") as f:
            json.dump({"items": [{"id": "i3", "status": "pass"}]}, f)
        logp = os.path.join(self.t.name, "adopted.log")
        cur = self.con.execute(
            "INSERT INTO runs(kind,branch,layer,commit_sha,base_sha,status,cores,pgid,workdir,report_path,log_path,"
            "timeout_s,units,started_at) VALUES('selftest','a','selftest','m0>a','m0','running','2',424242,?,?,?,600,1,900)",
            (wt, rep, logp))
        rid = cur.lastrowid
        _job = Job(layer="selftest", workdir=wt, cores=[2], timeout_s=600, report_path=rep, log_path=logp)
        os.makedirs(os.path.dirname(exit_path_for(_job)), exist_ok=True)
        with open(exit_path_for(_job), "w", encoding="utf-8") as f:
            f.write("{}")
        out = self.s._adopt_runs()
        self.assertIn(rid, out)
        self.assertEqual(self.con.execute("SELECT adopted FROM runs WHERE id=?", (rid,)).fetchone()[0], 1)
        j = self.s.jobs.pop(rid)
        self.s.pool.release(j.cores)
        self.s._record_reuse(j, JobResult("pass", 0, []))
        sets = self.rs.item_sets("selftest", self.tver, status="pass")
        self.rs.record_bad(TREE_OLD, "i1", self.tver, cmd=self.cmd, run_id=9, source="run 9", commit_sha="other")
        dec = reuse.plan_reuse(self.rs, self.repo, self.cfg, "selftest", "m0>a", TREE_OLD,
                               ["src/a.py"], self.tver, cmd=self.cmd)
        print(f"REUSE_TEST adopted_partial_skip sets={[s['items'] for s in sets]} remaining={dec['remaining'] if dec else None}")
        self.assertEqual([s["items"] for s in sets], [ITEMS])
        self.assertEqual(dec["remaining"], ["i1"])

    def test_light_tier_not_candidate(self):
        """light 層單項報告（run_all_light_tier）不寫候選。"""
        from types import SimpleNamespace
        from jet.executor import JobResult
        self.mk_reuse()
        rep = os.path.join(self.t.name, "rep_light.json")
        with open(rep, "w", encoding="utf-8") as f:
            json.dump({"items": [{"id": "run_all_light_tier", "status": "pass"}]}, f)
        cur = self.con.execute(
            "INSERT INTO runs(kind,branch,layer,commit_sha,base_sha,status,report_path,timeout_s,units,started_at)"
            " VALUES('selftest','a','selftest','m0>a','m0','running',?,600,1,1000)", (rep,))
        job = SimpleNamespace(run_id=cur.lastrowid, head_sha="a-1", kind="selftest", units=1,
                              handle=SimpleNamespace(job=SimpleNamespace(only=None)))
        self.s._record_reuse(job, JobResult("pass", 0, []))
        print("REUSE_TEST light_skip ok=1")
        self.assertEqual(self.rs.item_sets("selftest", self.tver), [])
        self.assertIsNone(self.rs.lookup("tree:m0>a", "run_all_light_tier", self.tver, cmd=self.cmd))


    def test_shadow_match_still_runs(self):
        """影子模式：判定可沿用仍實跑整輪，收工 reuse_shadow 三項皆 actual=pass、不判不一致。"""
        self.mk_reuse(shadow=True)
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.setup_branch(TREE_OLD)
        self.go(until=lambda: self.state("a") == "merged")
        launched = len(self.launch_self())
        rows = [r["detail"] for r in self.con.execute("SELECT detail FROM events WHERE kind='reuse_shadow'")]
        print(f"REUSE_TEST shadow_match launched={launched} shadow_lines={len(rows)}")
        self.assertEqual(launched, 1)
        self.assertEqual(len(rows), 3)
        self.assertTrue(all("actual=pass" in r for r in rows), rows)
        self.assertFalse(store.get_meta(self.con, "reuse_shadow_mismatch"))

    def test_shadow_mismatch_recorded(self):
        """影子模式不一致：沿用假設 pass 但實跑 i2 紅 → reuse_shadow 記 actual=fail 並留 mismatch。"""
        self.mk_reuse(shadow=True)
        self.seed_set("selftest", TREE_OLD, ITEMS)
        self.repo.add("a", reds={"i2"}, files=["src/a.py"])
        self.repo.trees["m0>a"] = TREE_OLD
        self.s.tick()
        self.approve_all("a")
        self.go(until=lambda: self.state("a") == "rejected")
        rows = [r["detail"] for r in self.con.execute("SELECT detail FROM events WHERE kind='reuse_shadow'")]
        mm = store.get_meta(self.con, "reuse_shadow_mismatch")
        print(f"REUSE_TEST shadow_mismatch lines={len(rows)} mismatch={bool(mm)}")
        self.assertTrue(any("item=i2" in r and "actual=fail" in r for r in rows), rows)
        self.assertTrue(mm)

class StoreRules(unittest.TestCase):
    def test_bad_never_overwritten_by_pass(self):
        import tempfile
        from jet import db
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        con = db.connect(os.path.join(t.name, "a.sqlite"))
        self.addCleanup(con.close)
        rs = reuse.DbReuseStore(con)
        self.assertTrue(rs.record_pass(TREE_OLD, "i1", "v1"))
        self.assertTrue(rs.record_bad(TREE_OLD, "i1", "v1"))
        self.assertFalse(rs.record_pass(TREE_OLD, "i1", "v1"))     # 曾紅過：綠不蓋壞
        self.assertIsNone(rs.lookup(TREE_OLD, "i1", "v1"))
        self.assertTrue(rs.has_bad(TREE_OLD, "i1", "v1"))
        # 不同工具版本是不同鑰匙
        self.assertTrue(rs.record_pass(TREE_OLD, "i1", "v2"))
        print("REUSE_TEST store_poison ok=1")


    def test_key_components(self):
        """鑰匙組成逐項不同都不沿用：指令、Godot 版本、plan 雜湊、核數、逾時。"""
        import tempfile
        from types import SimpleNamespace
        from jet import db
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        con = db.connect(os.path.join(t.name, "a.sqlite"))
        self.addCleanup(con.close)
        rs = reuse.DbReuseStore(con)
        cfg = SimpleNamespace(test_cmd=["t", "{layer}", "{ncores}"], reuse_godot_version="")
        base = dict(ncores=1, timeout_s=600, godot_version="4.6.2",
                    tool_file_hashes={"tests/plan.py": "h1"})
        tv = reuse.tool_version(cfg, **base)
        self.assertTrue(rs.record_pass(TREE_OLD, "i1", tv, cmd="run --seed=1"))
        cases = [
            ("key_cmd_diff", dict(tv=tv, cmd="run --seed=2")),
            ("key_godot_diff", dict(tv=reuse.tool_version(cfg, **{**base, "godot_version": "4.6.3"}), cmd="run --seed=1")),
            ("key_plan_diff", dict(tv=reuse.tool_version(cfg, **{**base, "tool_file_hashes": {"tests/plan.py": "h2"}}), cmd="run --seed=1")),
            ("key_ncores_diff", dict(tv=reuse.tool_version(cfg, **{**base, "ncores": 2}), cmd="run --seed=1")),
            ("key_timeout_diff", dict(tv=reuse.tool_version(cfg, **{**base, "timeout_s": 60}), cmd="run --seed=1")),
        ]
        for name, kw in cases:
            miss = rs.lookup(TREE_OLD, "i1", kw["tv"], cmd=kw["cmd"]) is None
            print(f"REUSE_TEST {name} miss={int(miss)}")
            self.assertTrue(miss, name)
        self.assertTrue(rs.lookup(TREE_OLD, "i1", tv, cmd="run --seed=1"))
        # 白名單：docs/ 全算，其餘只有 excluded 樹外 *.md
        self.assertTrue(reuse.is_doc_file("docs/anything.bin"))
        self.assertTrue(reuse.is_doc_file("README.md"))
        self.assertFalse(reuse.is_doc_file("tools/jet/run_tests.py"))
        self.assertFalse(reuse.is_doc_file("tools/x.md"))
        self.assertFalse(reuse.is_doc_file("game/x.md"))
        self.assertFalse(reuse.is_doc_file("data/x.md"))
        self.assertFalse(reuse.is_doc_file("tests/x.md"))
        print("REUSE_TEST whitelist ok=1")

if __name__ == "__main__":
    unittest.main()
