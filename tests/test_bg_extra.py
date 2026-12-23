"""TOOL-BG-FULL-NET：背景整輪跑完後對同一個 main 頭排背景加項（workflow.loop.extra）。

假執行器；印 BG_EXTRA_* 四行給看板單驗收用。"""
import json
import os
import unittest
from types import SimpleNamespace as NS

from jet import config, ops, store
from jet.leases import PRIOS
from tests.test_scheduler import Base

ONLY = "x_shop_netpair_rejoin_exp_flow"
EXTRA = [{"kind": "bgnet", "only": [ONLY], "cores": 3, "timeout_s": 900}]


class BgExtraBase(Base):
    def mk2(self, **over):
        loop = {"enabled": True, "extra": EXTRA}
        loop.update(over.pop("loop", {}))
        s = self.mk(workflow={"mode": "direct_merge", "loop": loop},
                    cores={"pool": "0-7", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 1}, **over)
        self.now = [1000.0]
        s.clock = lambda: self.now[0]
        return s

    def extra_jobs(self):
        return [j for j in self.ex.started if j.only == ONLY]

    def extra_runs(self):
        return list(self.con.execute("SELECT id, commit_sha, status FROM runs WHERE kind='bgextra' ORDER BY id"))

    def _fake_adopt(self):
        def adopt(job, pgid, remaining, elapsed):
            self.ex.live_cores.extend(job.cores)
            return NS(job=job, left=0, pgid=pgid)
        self.ex.adopt = adopt

    def _insert_running(self, rid, kind, sha, cores="1,2"):
        wd = os.path.join(self.t.name, f"wd{rid}")
        os.makedirs(wd, exist_ok=True)
        log_dir = os.path.join(self.t.name, "runs", str(rid))
        os.makedirs(log_dir, exist_ok=True)
        open(os.path.join(log_dir, "exit.json"), "w").write("{}")          # exit.json 在：視為還活著可接管
        self.con.execute("INSERT INTO runs(id,kind,status,layer,started_at,pgid,cores,workdir,commit_sha,base_sha,log_path,report_path,timeout_s,units) "
                         "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (rid, kind, "running", "gate", 1000.0, 4242, cores, wd, sha, sha,
                          os.path.join(log_dir, "output.log"), os.path.join(log_dir, "report.json"),
                          3600, len(cores.split(","))))
        return wd

    def _set_stuck(self, sha):
        """重現換版取消那晚的卡死狀態：閘門測完、加項開跑過（done 有頭）、finished 沒有、pending 空。"""
        store.set_meta(self.con, "round_open", json.dumps({"sha": sha, "started_at": 1000.0, "batch": 1}))
        store.set_meta(self.con, "loop_tested", sha)
        store.set_meta(self.con, "bg_extra_done", json.dumps({"bgnet": sha}))
        store.set_meta(self.con, "bg_extra_finished", json.dumps({}))
        store.set_meta(self.con, "bg_extra_pending", json.dumps({}))

    def _round_summary(self, sha):
        p = os.path.join(self.cfg.state_dir, "rounds", f"{sha}.json")
        if not os.path.exists(p):
            return None
        with open(p, encoding="utf-8") as f:
            return json.load(f)


class BgExtraTest(BgExtraBase):
    def test_launch_after_baseline(self):
        s = self.mk2()
        main = self.repo.main
        self.assertEqual(self.extra_jobs(), [])
        for _ in range(4):
            s.tick()
        runs = self.extra_runs()
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0][1], main)
        job = self.extra_jobs()[0]
        self.assertEqual(job.layer, "gate")
        self.assertEqual(job.timeout_s, 900)
        from jet.leases import KIND_PRIO
        prio = KIND_PRIO["bgextra"]
        self.assertEqual(prio, 3)
        print(f"\nBG_EXTRA_LAUNCH kind=bgnet sha={runs[0][1]} prio={prio} only={job.only} n={len(runs)}")
        # 沒跑 baseline 之前不會排：第一個開跑的一定是 baseline
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM runs ORDER BY id")]
        self.assertEqual(kinds[0], "baseline")

    def test_config_rejects_bad(self):
        base = {"git": {"remote": "x"}, "commands": {"test": ["t"]},
                "cores": {"pool": "0-7", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 1}}
        for bad in ([{"kind": "bgnet", "only": [], "cores": 3, "timeout_s": 900}],
                    [{"kind": "Bad!", "only": ["a"], "cores": 3, "timeout_s": 900}],
                    [{"kind": "bgnet", "only": ["a"], "cores": 0, "timeout_s": 900}],
                    [dict(EXTRA[0]), dict(EXTRA[0])], "x"):
            with self.assertRaises(config.ConfigError):
                config.parse(dict(base, workflow={"loop": {"extra": bad}}))
        self.assertEqual(config.parse(base).loop_extra, ())

    def test_dedup_and_head_change(self):
        s = self.mk2()
        m0 = self.repo.main
        for _ in range(4):
            s.tick()
        n_same = len(self.extra_runs())
        s._bg_extra_queue(m0)                                 # 同頭又跑完一輪 baseline：不重排
        store.set_meta(self.con, "loop_tested", "")          # 逼同頭再跑一輪 baseline
        for _ in range(4):
            s.tick()
        same_ok = len(self.extra_runs()) == n_same == 1
        # 換頭：舊頭排著還沒開跑的取消、新頭跑完 baseline 後排新頭
        store.set_meta(self.con, "bg_extra_pending", json.dumps({"bgnet": "old_head"}))
        self.repo.main = "m1"
        for _ in range(4):
            s.tick()
        runs = self.extra_runs()
        shas = [r[1] for r in runs]
        cancel_ok = "old_head" not in shas
        new_ok = shas == [m0, "m1"]
        ok = int(same_ok and cancel_ok and new_ok)
        print(f"\nBG_EXTRA_DEDUP ok={ok}")
        self.assertEqual(ok, 1, (n_same, shas))

    def test_yield_and_never_elevated(self):
        s = self.mk2()
        # 1) 有 normal 租約在排頭等核：bgnet 不開跑
        hog = ops.apply(self.con, "lease", {"owner": "hog", "cores": 7, "est_s": 10000, "max_s": 10000}, "t", self.now[0])["id"]
        store.set_meta(self.con, "bg_extra_pending", json.dumps({"bgnet": self.repo.main}))
        normal = ops.apply(self.con, "lease", {"owner": "n", "cores": 4, "est_s": 60, "prio": "normal"}, "t", self.now[0])["id"]
        for _ in range(3):
            s.tick()
        yielded = not self.extra_runs()
        # 2) 背景整輪逾期被抬成 normal：bgnet 不在升級名單、開跑的優先序仍是 3
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0] - 3 * 3600))
        elev = s._loop_elevated_kinds()
        not_elev = "bgextra" not in elev
        ops.apply(self.con, "lease-release", {"id": hog}, "t", self.now[0])
        ops.apply(self.con, "lease-release", {"id": normal}, "t", self.now[0])
        prios = []
        orig = s._acquire

        def spy(n, threads=None, seg=None, prio=None):
            prios.append(prio)
            return orig(n, threads, seg, prio=prio)
        s._acquire = spy
        store.set_meta(self.con, "loop_tested", self.repo.main)     # baseline 已測過，只剩加項
        store.set_meta(self.con, "loop_last_done_at", str(self.now[0]))
        s.leases.step()
        s._extra_step()
        launched_bg = bool(self.extra_runs()) and prios and prios[-1] == PRIOS["background"]
        ok = int(yielded and not_elev and bool(launched_bg))
        print(f"\nBG_EXTRA_YIELD ok={ok}")
        self.assertEqual(ok, 1, (yielded, elev, prios))

    def test_result_and_notify_no_block(self):
        s = self.mk2()
        posted = []
        s.item_results_poster = lambda *a, **k: posted.append(a)
        rows_seen = []
        from jet import item_results as ir
        orig = ir.build_rows

        def spy(*a, **k):
            r = orig(*a, **k)
            rows_seen.extend(r)
            return r
        ir.build_rows = spy
        self.addCleanup(setattr, ir, "build_rows", orig)
        self.repo.main_red = {ONLY}
        self.repo.add("a")
        for _ in range(3):
            s.tick()
        self.approve_all("a")
        for _ in range(30):
            s.tick()
        src = {r["source"] for r in rows_seen}
        posted_ok = int("bg_extra:bgnet" in src)
        ev = [json.loads(r[0]) for r in self.con.execute("SELECT detail FROM events WHERE kind='bg_extra_red'")]
        notify = sum(1 for d in ev if d["main_sha"] == "m0")       # 每個頭紅一次發一則
        self.assertTrue(s._extra_done(self.repo.main))
        block = int("a" not in self.merged())
        print(f"\nBG_EXTRA_RESULT posted={posted_ok} notify={notify} block={block}")
        self.assertEqual((posted_ok, notify, block), (1, 1, 0), src)

    def test_adopt_kind(self):
        """FIX-JET-ADOPT-BGEXTRA：開跑時記 bg_extra_runs；換版接管認得種類，跑完寫 finished、輪收得掉；查不到表照舊不接。"""
        s = self.mk2(loop={"continuous": True})
        main = self.repo.main
        self.assertTrue(s._launch_extra(dict(EXTRA[0]), main, ONLY))
        rid0 = next(iter(s.jobs))
        rec_ok = json.loads(store.get_meta(self.con, "bg_extra_runs") or "{}") == {str(rid0): "bgnet"}
        # 換版後的新行程：資料庫裡是 running 的加項 + 開跑時已記下的接管表
        s = self.mk2(loop={"continuous": True})
        main = self.repo.main
        self._insert_running(9, "bgextra", main)
        store.set_meta(self.con, "bg_extra_runs", json.dumps({"9": "bgnet"}))
        store.set_meta(self.con, "bg_extra_done", json.dumps({"bgnet": main}))
        store.set_meta(self.con, "round_open", json.dumps({"sha": main, "started_at": 1000.0, "batch": 1}))
        store.set_meta(self.con, "loop_tested", main)
        self._fake_adopt()
        out = s._adopt_runs()
        adopt_ok = 9 in out and out[9].kind == "bgextra" and out[9].extra_kind == "bgnet"
        s._collect()
        fin_ok = json.loads(store.get_meta(self.con, "bg_extra_finished") or "{}").get("bgnet") == main
        removed_ok = "9" not in json.loads(store.get_meta(self.con, "bg_extra_runs") or "{}")
        s._round_step()
        round_ok = not store.get_meta(self.con, "round_open")        # 這一輪收得掉
        self._insert_running(10, "bgextra", main, cores="3,4")       # 表裡查不到種類：照舊不接
        not_in_table_ok = 10 not in s._adopt_runs()
        ok = int(rec_ok and adopt_ok and fin_ok and removed_ok and round_ok and not_in_table_ok)
        print(f"\nADOPT_BG_TEST case=adopt_kind ok={ok}")
        self.assertEqual(ok, 1, (rec_ok, adopt_ok, fin_ok, removed_ok, round_ok, not_in_table_ok))

    def test_stuck_new_head(self):
        """FIX-JET-ADOPT-BGEXTRA：main 已換頭又卡死時，一個 tick 放掉這輪，下一個 tick 新頭開閘門。"""
        s = self.mk2(loop={"continuous": True})
        old, new = "old0000001", "new0000002"
        self._set_stuck(old)
        self.repo.main = new
        with self.assertLogs("jet", level="INFO") as cm:
            s.tick()
        dropped = not store.get_meta(self.con, "round_open")
        logged = any(f"ROUND_UNSTICK sha={old[:9]} why=drop missing=1" in x for x in cm.output)
        ev_ok = any("ROUND_UNSTICK" in r[0] for r in self.con.execute(
            "SELECT detail FROM events WHERE kind='round_unstick' ORDER BY id"))
        s.tick()
        baselines = [r[0] for r in self.con.execute(
            "SELECT commit_sha FROM runs WHERE kind='baseline' ORDER BY id")]
        ro = json.loads(store.get_meta(self.con, "round_open") or "null") or {}
        new_gate_ok = baselines == [new] and ro.get("sha") == new
        ok = int(dropped and logged and ev_ok and new_gate_ok)
        print(f"\nADOPT_BG_TEST case=stuck_new_head ok={ok}")
        self.assertEqual(ok, 1, (dropped, logged, ev_ok, baselines, ro))

    def test_stuck_same_head(self):
        """FIX-JET-ADOPT-BGEXTRA：main 沒換頭時重新排沒跑完的種類；同頭同種重排 2 次，第 3 次記 cancelled 收掉、摘要不是綠。"""
        s = self.mk2(loop={"continuous": True})
        main = self.repo.main
        s.main = main
        self._set_stuck(main)
        store.set_meta(self.con, "round_green_sha", "prev_green")

        def cancel_all_extras():
            for rid, j in list(s.jobs.items()):
                if j.kind == "bgextra":
                    s.jobs.pop(rid)
                    s.pool.release(j.cores)
                    for c in j.cores:
                        if c in self.ex.live_cores:
                            self.ex.live_cores.remove(c)
                    self.con.execute("UPDATE runs SET status='cancelled', finished_at=? WHERE id=?", (1000.0, rid))

        def extras_running():
            return any(j.kind == "bgextra" for j in s.jobs.values())

        with self.assertLogs("jet", level="INFO") as cm:
            s._extra_step()
            launched1 = extras_running()
            cancel_all_extras()
            s._extra_step()
            launched2 = extras_running()
            cancel_all_extras()
            s._extra_step()
            launched3 = extras_running()
        counts = (json.loads(store.get_meta(self.con, "bg_extra_requeue") or "{}").get(main) or {})
        done_ok = s._extra_done(main)
        s._round_step()
        sm = self._round_summary(main)
        bg = next((j for j in (sm or {}).get("jobs", []) if j["name"] == "bgnet"), {}) if sm else {}
        not_green = bool(sm) and "bgnet" in sm["red"] and bg.get("verdict") == "red" \
            and store.get_meta(self.con, "round_green_sha") == "prev_green" \
            and not store.get_meta(self.con, "round_open")
        logged = sum("ROUND_UNSTICK" in x and "why=requeue missing=1" in x for x in cm.output)
        ok = int(launched1 and launched2 and not launched3 and counts.get("bgnet") == 2
                 and done_ok and not_green and logged >= 1)
        print(f"\nADOPT_BG_TEST case=stuck_same_head ok={ok}")
        self.assertEqual(ok, 1, (launched1, launched2, launched3, counts, done_ok, sm))

    def test_no_false_unstick(self):
        """FIX-JET-ADOPT-BGEXTRA：加項還在跑、或閘門還在跑、或閘門還沒測完 → 不動。"""
        s = self.mk2(loop={"continuous": True})
        main = self.repo.main
        s.main = main
        self._set_stuck(main)

        def unchanged():
            return bool(store.get_meta(self.con, "round_open")) \
                and not json.loads(store.get_meta(self.con, "bg_extra_pending") or "{}") \
                and not (json.loads(store.get_meta(self.con, "bg_extra_requeue") or "{}") or {}) \
                and self.con.execute("SELECT COUNT(*) FROM events WHERE kind='round_unstick'").fetchone()[0] == 0

        s.jobs[991] = NS(kind="bgextra", extra_kind="bgnet", head_sha=main)
        s._extra_step()
        running_ok = unchanged()
        s.jobs.pop(991, None)
        s.jobs[992] = NS(kind="baseline", extra_kind=None, head_sha=main)
        s._extra_step()
        gate_running_ok = unchanged()
        s.jobs.pop(992, None)
        store.set_meta(self.con, "loop_tested", "")
        s._extra_step()
        gate_not_done_ok = unchanged()
        ok = int(running_ok and gate_running_ok and gate_not_done_ok)
        print(f"\nADOPT_BG_TEST case=no_false_unstick ok={ok}")
        self.assertEqual(ok, 1, (running_ok, gate_running_ok, gate_not_done_ok))


if __name__ == "__main__":
    unittest.main()
