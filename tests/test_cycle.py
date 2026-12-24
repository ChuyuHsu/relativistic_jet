"""TOOL-STAGING-CYCLE：六步週期（CYCLE-STATE）、整輪跑 staging＋軟搶佔（ROUND-TARGET）、穩定化先跑子集（SUBSET-RERUN）、
WIP 上限只收修卡（WIP-CAP）。每個案例印一行 <前綴>_TEST case=<> ok=<0|1> 給驗收表讀（門檻規格定）。"""
import json
import unittest

from jet import config, store
from tests.test_cardflow import CF
from tests.test_gitops import Base as GBase, sh

GIT = {"staging": "staging", "staging_patterns": ["dev/stg/*"]}
NOLOOP = {"mode": "direct_merge", "loop": {"enabled": False}}
LOOP = {"mode": "direct_merge", "loop": {"enabled": True, "continuous": True}}


def emit_case(prefix, case, ok):
    print(f"\n{prefix}_TEST case={case} ok={1 if ok else 0}")


class CycleBase(CF):
    def mk_cyc(self, mode="push", workflow=NOLOOP, wip=None, cycle=None, stable="m0", delay=0):
        pol = {"cycle": mode}
        if wip:
            pol["wip_cap"] = wip
        over = {"git": dict(GIT), "workflow": workflow, "policy": pol,
                "commands": {"test": ["t"], "stable_gate": ["gate", "{sha}", "{stable}", "{results}"]}}
        if cycle:
            over["cycle"] = cycle
        s = self.mk(delay=delay, **over)
        self.repo.stable = stable
        self.gate_calls, self.hooks = [], []

        def gate(sha, cur, summary, *extra):
            self.gate_calls.append((sha, cur, extra, summary))
            bad = [i["item"] for i in summary["items"] if i["status"] != "pass"]
            return {"ok": not bad and summary["finished"], "outside": bad, "mode": "cycle"}
        s.stable_runner = gate
        s.cycle_hook_runner = self.hooks.append
        return s

    def cyc(self):
        return self.s._cycle_get()

    def states(self):
        return [e["state"] for e in self.hooks if e["kind"] == "state"]

    def set_cyc(self, **st):
        store.set_meta(self.con, "cycle_state", json.dumps(st))


class CycleState(CycleBase):
    def test_full_cycle(self):
        """目的：一個週期走完六步：切版→全量紅→修卡合進 staging→子集綠→全量綠→推 stable→回流 main→回到累積。"""
        self.mk_cyc()
        self.repo.main_red = {"x"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        cut_ok = self.repo.created == [("m0", "staging")] and self.cyc()["reds"] == ["x"]
        self.repo.add("dev/stg/fix1", fixes={"x"})
        self.appr("dev/stg/fix1")
        self.go(until=lambda: self.cyc()["state"] == "ACCUMULATE" and self.cyc().get("promoted_at"))
        stg = "m0>dev/stg/fix1"
        ok = (cut_ok and self.repo.staging == stg and self.repo.stable == stg
              and ("stable" in [b for _, b, _ in self.repo.push_log])
              and self.repo.bm_log == [(stg, "m0")] and self.repo.main == "m0~bm"
              and self.states() == ["CUT", "FULL_TEST", "STABILIZE", "FULL_TEST", "PROMOTE", "BACK_MERGE", "ACCUMULATE"]
              and all(c[2] == ("--cycle",) for c in self.gate_calls))
        emit_case("CYC", "full_cycle", ok)
        self.assertTrue(ok, f"states={self.states()} staging={self.repo.staging} stable={self.repo.stable} main={self.repo.main}")
        hook_ok = {"state", "promote"} <= {e["kind"] for e in self.hooks} and all("mode" in e for e in self.hooks)
        emit_case("CYC", "hook_called", hook_ok)
        self.assertTrue(hook_ok)

    def test_notify_and_log(self):
        """週期事件送看板時欄位攤平（cycle_kind、state、why）；state_dir/cycle/log.jsonl 有事件與單的 CPU 秒。"""
        from jet import notify
        self.mk_cyc()
        self.go(until=lambda: self.cyc()["state"] == "ACCUMULATE" and self.cyc().get("promoted_at"))
        rows = self.events("cycle")
        e = notify._enrich(self.con, rows[0])
        self.assertEqual((e["cycle_kind"], e["state"], e["from"]), ("state", "CUT", "ACCUMULATE"))
        import os
        with open(os.path.join(self.cfg.state_dir, "cycle", "log.jsonl"), encoding="utf-8") as f:
            recs = [json.loads(x) for x in f]
        self.assertTrue(any(r["rec"] == "run" and r["kind"] == "cycle" for r in recs))
        self.assertTrue(any(r["rec"] == "event" and r["kind"] == "promote" for r in recs))

    def test_cut_nonff_refused(self):
        """遠端 staging 不是 main 的祖先（上一輪回流沒做完）：不切，印 refused=staging_nonff，停在原狀態。"""
        self.mk_cyc()
        self.repo.staging = "sX"
        self.repo.broken.add(("sX", "m0"))
        with self.assertLogs("jet", level="INFO") as cm:
            self.tick(3)
        ok = (any("CYCLE refused=staging_nonff" in x for x in cm.output) and self.cyc()["state"] == "ACCUMULATE"
              and self.repo.staging == "sX" and self.repo.push_log == [] and not self.ex.started)
        emit_case("CYC", "cut_nonff_refused", ok)
        self.assertTrue(ok, cm.output)

    def test_wip_cap_cut(self):
        """離上次切版還沒滿 4 小時，但 main 領先 stable 到 20 張就切。"""
        self.mk_cyc(stable="s0")
        self.set_cyc(state="ACCUMULATE", cut_at=self.t[0])
        self.tick(2)
        not_yet = self.cyc()["state"] == "ACCUMULATE"
        self.repo.wip_n = 20
        self.s._wip_cache = None            # 假 repo 同一對 (stable, main) 換了答案；真 git 同一對答案不變，快取有效
        with self.assertLogs("jet", level="INFO") as cm:
            self.tick(1)
        ok = not_yet and any("CYCLE state=CUT" in x and "why=wip n=20 cap=20" in x for x in cm.output) \
            and self.cyc()["state"] in ("CUT", "FULL_TEST")
        emit_case("CYC", "wip_cap_cut", ok)
        self.assertTrue(ok, cm.output)

    def test_revert_due(self):
        """同一紅項修兩次還紅：印 revert_due、發事件；排隊器不自己 revert。"""
        self.mk_cyc()
        self.repo.main_red = {"x"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        for n in ("dev/stg/a", "dev/stg/b"):
            self.repo.add(n)
            self.appr(n)
            self.go(until=lambda: self.state(n) == "merged" and not self.s._cycle_running()
                    and self.cyc()["staging_sha"] == self.repo.staging)
            self.tick(2)
        due = [e for e in self.hooks if e["kind"] == "revert_due"]
        ok = (len(due) == 1 and due[0]["item"] == "x" and due[0]["tries"] == 2 and self.cyc()["state"] == "STABILIZE"
              and self.cyc()["fix_tries"] == {"x": 2} and self.repo.main == "m0")
        emit_case("CYC", "revert_due", ok)
        self.assertTrue(ok, f"due={due} st={self.cyc()}")

    def test_fix_tries_scoped(self):
        """修卡只替它 red_items 列的項目加一：修 A 的卡合進兩次，B 的 tries 還是 0，A 走 revert（裁定 1 第 4 條）。
        卡上沒有 red_items 才退回全加，並印 CYCLE fix_try_fallback。"""
        self.mk_cyc()
        self.repo.main_red = {"a", "b"}
        self.s.card_red_fetch = lambda br: ["a"] if br.startswith("dev/stg/fix-a") else None
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        for n in ("dev/stg/fix-a1", "dev/stg/fix-a2"):
            self.repo.add(n)
            self.appr(n)
            self.go(until=lambda: self.state(n) == "merged" and not self.s._cycle_running()
                    and self.cyc()["staging_sha"] == self.repo.staging)
            self.tick(2)
        tries = self.cyc()["fix_tries"]
        due = [e["item"] for e in self.hooks if e["kind"] == "revert_due"]
        scoped = tries.get("a") == 2 and tries.get("b", 0) == 0 and due == ["a"]
        self.repo.add("dev/stg/manual"); self.appr("dev/stg/manual")
        with self.assertLogs("jet", level="INFO") as cm:
            self.go(until=lambda: self.state("dev/stg/manual") == "merged" and not self.s._cycle_running()
                    and self.cyc()["staging_sha"] == self.repo.staging)
            self.tick(2)
        fb = any("CYCLE fix_try_fallback card=dev/stg/manual items=a,b" in x for x in cm.output) \
            and self.cyc()["fix_tries"].get("b") == 1
        ok = scoped and fb
        emit_case("CYC", "fix_tries_scoped", ok)
        self.assertTrue(ok, f"tries={tries} due={due} after={self.cyc()['fix_tries']}")

    def test_backmerge_conflict(self):
        """回流撞檔：不解，印 backmerge_conflict、發事件，停在 BACK_MERGE；main 只收 dev/backmerge-*。"""
        self.mk_cyc()
        self.repo.bm_conflict = ["game/a.gd"]
        self.repo.broken.add(("stg1", "m0"))
        self.set_cyc(state="PROMOTE", staging_sha="stg1", cut_at=self.t[0], reds=[], fix_tries={})
        with self.assertLogs("jet", level="INFO") as cm:
            self.tick(2)
        self.repo.add("dev/normal1"); self.appr("dev/normal1")
        self.repo.add("dev/backmerge-stg1"); self.appr("dev/backmerge-stg1")
        self.go(until=lambda: self.state("dev/backmerge-stg1") == "merged")
        self.tick(3)
        ev = [e for e in self.hooks if e["kind"] == "backmerge_conflict"]
        ok = (any("CYCLE backmerge_conflict files=game/a.gd" in x for x in cm.output) and len(ev) >= 1
              and ev[0]["files"] == ["game/a.gd"] and self.cyc()["state"] == "BACK_MERGE"
              and self.state("dev/normal1") == "queued" and self.repo.stable == "stg1")
        emit_case("CYC", "backmerge_conflict", ok)
        self.assertTrue(ok, f"st={self.cyc()} normal={self.state('dev/normal1')}")

    def test_dry_no_push(self):
        """dry：每步照算照印照發事件，但不推 staging、stable、main；修卡也不合進 staging；一般卡照合。"""
        self.mk_cyc(mode="dry")
        self.repo.add("dev/stg/fix1"); self.appr("dev/stg/fix1")
        self.repo.add("dev/n1"); self.appr("dev/n1")
        with self.assertLogs("jet", level="INFO") as cm:
            self.go(until=lambda: "ACCUMULATE" in self.states() and self.state("dev/n1") == "merged")
        ok = (self.repo.staging is None and self.repo.stable == "m0" and self.repo.created == []
              and [p for p in self.repo.push_log if p[1] in ("staging", "stable")] == []
              and self.repo.main == "m0>dev/n1" and self.state("dev/stg/fix1") == "queued"
              and any("CYCLE would_push stable=" in x for x in cm.output)
              and any("CYCLE would_push staging=" in x for x in cm.output)
              and self.states()[:4] == ["CUT", "FULL_TEST", "PROMOTE", "BACK_MERGE"])
        emit_case("CYC", "dry_no_push", ok)
        self.assertTrue(ok, f"states={self.states()} main={self.repo.main} push={self.repo.push_log}")

    def test_off_does_nothing_and_config(self):
        self.mk_cyc(mode="off")
        self.tick(3)
        self.assertEqual((self.hooks, self.repo.push_log, store.get_meta(self.con, "cycle_state")), ([], [], None))
        base = {"git": {"remote": "x"}, "paths": {"state_dir": "s"}, "cores": {"pool": "0-3"}, "commands": {"test": ["t"]}}
        self.assertEqual(config.parse(base).cycle_mode, "off")
        old = json.loads(json.dumps(base))
        old["policy"] = {"stable_advance": "dry"}
        old["commands"]["stable_gate"] = ["g"]
        old["git"].update(GIT)
        with self.assertLogs("jet", level="WARNING") as cm:
            c_old = config.parse(old)
        self.assertEqual((c_old.stable_advance, c_old.cycle_mode), ("dry", "off"))   # 舊名照讀照舊做，週期不會自己開
        self.assertTrue(any("deprecated=policy.stable_advance" in x for x in cm.output))
        bad = json.loads(json.dumps(base))
        bad["policy"] = {"cycle": "push"}
        bad["commands"]["stable_gate"] = ["g"]
        with self.assertRaises(config.ConfigError):                       # 沒設 git.staging
            config.parse(bad)


class RoundTarget(CycleBase):
    def test_round_on_staging(self):
        """穩定化時整輪跑 staging 頭（種類 cycle、urgent），main 的整輪讓出。"""
        self.mk_cyc(workflow=LOOP)
        self.repo.main_red = {"x"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        n_base = sum(1 for j in self.ex.started if j.workdir == "m0" and not j.only)
        self.repo.main = "m1"
        self.tick(4)
        started_m1 = [j for j in self.ex.started if j.workdir == "m1"]
        cyc_runs = self.con.execute("SELECT kind, commit_sha FROM runs WHERE kind='cycle'").fetchall()
        ok = bool(cyc_runs) and cyc_runs[0]["commit_sha"] == "m0" and not started_m1 and n_base >= 1
        emit_case("RT", "round_on_staging", ok)
        self.assertTrue(ok, f"cyc={[tuple(r) for r in cyc_runs]} m1={started_m1}")

    def test_round_on_main(self):
        """其他狀態（累積中、切版還沒到）照跑 main 頭的整輪。"""
        self.mk_cyc(workflow=LOOP)
        self.set_cyc(state="ACCUMULATE", cut_at=self.t[0])
        self.tick(2)
        kinds = [r["kind"] for r in self.con.execute("SELECT kind FROM runs WHERE commit_sha='m0'")]
        ok = "baseline" in kinds and "cycle" not in kinds
        emit_case("RT", "round_on_main", ok)
        self.assertTrue(ok, kinds)

    def test_separate_red(self):
        """staging 輪次的紅不寫進 main 的紅（mainred、main 基準），只記在週期狀態。"""
        self.mk_cyc()
        self.repo.main_red = {"x"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        ok = (self.cyc()["reds"] == ["x"] and self.s._main_red() is None
              and store.get_baseline(self.con, "m0", "gate") is None
              and not self.con.execute("SELECT 1 FROM run_items ri JOIN runs r ON r.id=ri.run_id WHERE r.kind='cycle'").fetchone())
        emit_case("RT", "separate_red", ok)
        self.assertTrue(ok, f"st={self.cyc()} mainred={self.s._main_red()}")

    def _occupy(self, n_left=0):
        """把核池佔到只剩 n_left 顆（模擬開發機忙），讓週期工作等核。"""
        free = sorted(set(self.s.pool.all) - set(self.s.pool.busy))
        take = free[:len(free) - n_left]
        self.s.pool.busy.update(take) if isinstance(self.s.pool.busy, set) else None
        return take

    def test_soft_preempt(self):
        """週期工作在等核：normal／background 的新工作（整輪、完整層、低優先租約）一律不發新核，印 LEASE hold_low。"""
        self.mk_cyc(workflow=LOOP)
        self.s._cycle_urgent_wait = "cycle"
        with self.assertLogs("jet", level="INFO") as cm:
            refused_bg = not self.s._launch("baseline", "gate", "m0", 1, 60, base_sha="m0")
            refused_night = not self.s._launch("nightly", "gate", "m0", 1, 60, base_sha="m0")
            self.s._cycle_hold_report()
        self.assertEqual(self.s._cycle_hold_prio(), 2)
        allowed_cycle = self.s._launch("cycle", "gate", "m0", 1, 60, base_sha="m0", head_sha="m0")
        ok = refused_bg and refused_night and allowed_cycle \
            and any("LEASE hold_low reason=urgent_waiting n=2" in x for x in cm.output)
        emit_case("RT", "soft_preempt", ok)
        self.assertTrue(ok, cm.output)

    def test_no_cancel_running(self):
        """軟搶佔不取消、不殺跑到一半的工作。"""
        self.mk_cyc(workflow=LOOP, delay=50)
        self.set_cyc(state="ACCUMULATE", cut_at=self.t[0])
        self.tick(2)
        running = [j for j in self.s.jobs.values() if j.kind == "baseline"]
        self.s._cycle_urgent_wait = "cycle"
        self.tick(3)
        ok = bool(running) and all(j in self.s.jobs.values() for j in running) and not self.ex.cancelled
        emit_case("RT", "no_cancel_running", ok)
        self.assertTrue(ok)


class SubsetRerun(CycleBase):
    def _to_stabilize(self, fixes):
        self.mk_cyc()
        self.repo.main_red = {"x", "y"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        n0 = len(self.ex.started)
        self.repo.add("dev/stg/fix1", fixes=fixes)
        self.appr("dev/stg/fix1")
        self.go(until=lambda: self.state("dev/stg/fix1") == "merged")
        self.go(until=lambda: any(j.only for j in self.ex.started[n0:] if j.layer == "gate"))
        return n0

    def test_subset_first(self):
        """修卡合入 staging 後，先只跑 reds 那幾項（子集，urgent）。"""
        n0 = self._to_stabilize({"x", "y"})
        gate_jobs = [j for j in self.ex.started[n0:] if j.layer == "gate"]
        kinds = [r["kind"] for r in self.con.execute("SELECT kind FROM runs WHERE kind LIKE 'cycle%' ORDER BY id")]
        ok = gate_jobs[0].only == "x,y" and gate_jobs[0].workdir == "m0>dev/stg/fix1" and "cycle_subset" in kinds
        emit_case("SR", "subset_first", ok)
        self.assertTrue(ok, f"{[(j.only, j.workdir) for j in gate_jobs]}")

    def test_full_after_subset(self):
        """子集全過才再跑一次全量。"""
        n0 = self._to_stabilize({"x", "y"})
        self.go(until=lambda: self.cyc()["state"] in ("ACCUMULATE", "BACK_MERGE"))
        gate_jobs = [j for j in self.ex.started[n0:] if j.layer == "gate"]
        ok = len(gate_jobs) >= 2 and gate_jobs[0].only == "x,y" and gate_jobs[1].only is None \
            and "FULL_TEST" in self.states()[3:]
        emit_case("SR", "full_after_subset", ok)
        self.assertTrue(ok, f"{[(j.only, j.workdir) for j in gate_jobs]} {self.states()}")

    def test_subset_red_stays(self):
        """子集還紅：留在穩定化，紅項 fix_tries 加一，不跑全量。"""
        n0 = self._to_stabilize({"x"})
        self.tick(4)
        gate_jobs = [j for j in self.ex.started[n0:] if j.layer == "gate"]
        ok = (self.cyc()["state"] == "STABILIZE" and self.cyc()["reds"] == ["y"]
              and self.cyc()["fix_tries"] == {"x": 1, "y": 1} and all(j.only for j in gate_jobs))
        emit_case("SR", "subset_red_stays", ok)
        self.assertTrue(ok, f"st={self.cyc()} jobs={[(j.only, j.workdir) for j in gate_jobs]}")


class WipCap(CycleBase):
    def _run(self, mode, name):
        self.mk_cyc(mode="off", wip=mode, stable="s0")
        self.repo.wip_n = 20
        self.repo.add(name); self.appr(name)
        with self.assertLogs("jet", level="INFO") as cm:
            self.go(30, until=lambda: self.state(name) == "merged" or
                    (self.state(name) == "queued" and any("WIP_CAP" in x for x in cm.output)))
            self.tick(3)
        return cm.output

    def test_hold_general(self):
        """on：main 領先 stable ≥20 張，一般卡放行了也不合，印 WIP_CAP hold，卡留在已放行。"""
        out = self._run("on", "dev/feature1")
        ok = self.state("dev/feature1") == "queued" and self.repo.main == "m0" \
            and any("WIP_CAP hold card=dev/feature1 n=20 cap=20" in x for x in out) \
            and json.loads(store.get_meta(self.con, "obs_wip")) == {"n": 20, "cap": 20, "mode": "on"}
        emit_case("WC", "hold_general", ok)
        self.assertTrue(ok, out)

    def test_fix_passes(self):
        """修卡（dev/fix-*、dev/hotfix-*、dev/revert-*、dev/backmerge-*）照合。"""
        self._run("on", "dev/fix-a")
        ok = self.state("dev/fix-a") == "merged" and self.s._wip_hold("dev/hotfix-b") is False \
            and self.s._wip_hold("dev/revert-c") is False and self.s._wip_hold("dev/backmerge-d") is False \
            and self.s._wip_hold("dev/stg/e") is False
        emit_case("WC", "fix_passes", ok)
        self.assertTrue(ok)

    def test_dry_merges(self):
        """dry：只印 WIP_CAP would_hold，照合。"""
        out = self._run("dry", "dev/feature1")
        ok = self.state("dev/feature1") == "merged" and any("WIP_CAP would_hold card=dev/feature1" in x for x in out)
        emit_case("WC", "dry_merges", ok)
        self.assertTrue(ok, out)


class CycleGit(GBase):
    """真 git：建 staging（不 force）、回流 --no-ff（兩邊都是祖先／撞檔回檔名）、數排隊器合入提交。"""
    def test_create_backmerge_count(self):
        r = self.repo
        m0 = r.main_sha()
        r.create_branch(m0, "staging")
        with self.assertRaises(Exception):
            r.create_branch(m0, "staging")                  # 已經有就不重建
        self.write("b.txt", "staging fix\n"); self.commit("修\n\n壓合自 abc123")
        sh(self.dev, "push", "-q", "origin", "HEAD:staging")
        sh(self.dev, "reset", "-q", "--hard", m0)
        self.write("c.txt", "main new\n"); self.commit("新功能\n\n壓合自 def456")
        self.write("d.txt", "docs\n"); self.commit("純文件")
        sh(self.dev, "push", "-q", "origin", "HEAD:main")
        r.fetch()
        stg, main = r.branch_sha("staging"), r.main_sha()
        self.assertEqual(r.queue_merge_count(m0, main), 1)
        new, files = r.back_merge(stg, main)
        self.assertEqual(files, [])
        self.assertTrue(r.is_ancestor(stg, new) and r.is_ancestor(main, new))
        self.write("b.txt", "main conflict\n"); self.commit("撞")
        sh(self.dev, "push", "-q", "origin", "HEAD:main")
        r.fetch()
        self.assertEqual(r.back_merge(stg, r.main_sha()), (None, ["b.txt"]))


class CycleRestart(CycleBase):
    def test_subset_relaunched_after_restart(self):
        """子集跑到一半排隊器重啟（工作清空）：穩定化看到沒在跑、pending 還在，就重排同一個子集（一審 2）。"""
        self.mk_cyc(delay=3)
        self.repo.main_red = {"x"}
        self.go(until=lambda: self.cyc()["state"] == "STABILIZE")
        self.repo.add("dev/stg/a"); self.appr("dev/stg/a")
        self.go(until=lambda: any(j.kind == "cycle_subset" for j in self.s.jobs.values()))
        for rid in list(self.s.jobs):
            if self.s.jobs[rid].kind == "cycle_subset":
                self.s.jobs.pop(rid)                     # 模擬重啟：工作不見了
        self.assertEqual(self.cyc()["pending"], "subset")
        self.tick(2)
        self.assertTrue(any(j.kind == "cycle_subset" for j in self.s.jobs.values()))


class RedItemsToken(unittest.TestCase):
    """TOOL-JET-REDITEMS-TOKEN：週期抓紅項（_card_red_items 打 /api/cards）改用讀取 token，
    順序 cycle.board_token_file → wt_gc.board_token_file → source.token_file；
    /api/queue（source 清單）照舊用 queue token，兩邊互不借用；
    抓不到照舊只印 red_items_fetch_fail 警告回 None，不擋週期（_cycle_note_staging_merge 退回全加）。"""

    READ_TOK = "read-token-value"
    QUEUE_TOK = "queue-token-value"
    WRONG_TOK = "wrong-token-value"

    def setUp(self):
        import http.server
        import os
        import tempfile
        import threading
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.seen = []                                  # [(path, authorization, status)]
        seen = self.seen
        read_tok, queue_tok = self.READ_TOK, self.QUEUE_TOK

        class Board(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, obj):
                seen.append((self.path, self.headers.get("Authorization") or "", code))
                body = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                auth = self.headers.get("Authorization") or ""
                if self.path.startswith("/api/cards"):
                    if auth == "Bearer " + read_tok:
                        self._send(200, [{"branch": "dev/stg/fix1",
                                           "red_items": [{"item": "x"}, {"item": "y"}]}])
                    else:
                        self._send(401, {"error": "unauthorized"})
                elif self.path.startswith("/api/queue"):
                    if auth == "Bearer " + queue_tok:
                        self._send(200, [{"branch": "dev/stg/fix1"}])
                    else:
                        self._send(401, {"error": "unauthorized"})
                else:
                    self._send(404, {"error": "not found"})

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Board)
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.srv.shutdown)
        self.base = "http://127.0.0.1:%d" % self.srv.server_address[1]
        self.read_file = self._tokfile("read.txt", self.READ_TOK)
        self.queue_file = self._tokfile("queue.txt", self.QUEUE_TOK)
        self.wrong_file = self._tokfile("wrong.txt", self.WRONG_TOK)

    def _tokfile(self, name, text):
        import os
        p = os.path.join(self.t.name, name)
        with open(p, "w", encoding="utf-8") as f:
            f.write(text + "\n")
        return p

    def _obj(self, cycle=None, wt_gc=None, source_tok=None):
        from types import SimpleNamespace
        from jet.sched_cycle import CycleMixin
        cfg = SimpleNamespace(
            cycle_board_token_file=cycle or "",
            wt_gc_board_token_file=wt_gc or "",
            source={"url": self.base + "/api/queue/desired",
                    "token_file": source_tok if source_tok is not None else self.queue_file,
                    "timeout_s": 5})
        o = CycleMixin.__new__(CycleMixin)
        o.cfg = cfg
        return o

    def _direct(self, path, tok):
        import urllib.error
        import urllib.request
        req = urllib.request.Request(self.base + path,
                                     headers={"Authorization": "Bearer " + tok})
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status
        except urllib.error.HTTPError as e:
            return e.code

    def test_cards_read_token_and_queue_token_both_200(self):
        """假看板：/api/cards 只認讀取 token、/api/queue 只認 queue token；
        _card_red_items 走 cycle.board_token_file（優先於 wt_gc 與 source）拿到紅項，
        source 清單那條路（source.http_fetch 打 /api/queue/desired）用 queue token 拿到 200。"""
        from jet import source
        o = self._obj(cycle=self.read_file, wt_gc=self.wrong_file)
        items = o._card_red_items("dev/stg/fix1")
        entries = source.http_fetch(self.base + "/api/queue/desired", self.queue_file, 5)
        cards_auth = [a for p, a, s in self.seen if p.startswith("/api/cards")]
        queue_auth = [a for p, a, s in self.seen if p.startswith("/api/queue")]
        ok = (items == ["x", "y"] and [e["branch"] for e in entries] == ["dev/stg/fix1"]
              and cards_auth == ["Bearer " + self.READ_TOK]
              and queue_auth == ["Bearer " + self.QUEUE_TOK]
              and self._direct("/api/cards", self.QUEUE_TOK) == 401
              and self._direct("/api/queue/desired", self.READ_TOK) == 401)
        emit_case("RIT", "cards_read_token_queue_token", ok)
        self.assertTrue(ok, f"items={items} entries={entries} seen={self.seen}")

    def test_token_fallback_order(self):
        """沒設 cycle.board_token_file 時退回 wt_gc.board_token_file，再沒有才用 source.token_file。"""
        o1 = self._obj(wt_gc=self.read_file)
        items1 = o1._card_red_items("dev/stg/fix1")
        o2 = self._obj(source_tok=self.read_file)
        items2 = o2._card_red_items("dev/stg/fix1")
        ok = items1 == ["x", "y"] and items2 == ["x", "y"]
        emit_case("RIT", "token_fallback_order", ok)
        self.assertTrue(ok, f"wt_gc={items1} source={items2} seen={self.seen}")

    def test_fetch_fail_warns_only(self):
        """權杖全錯（假看板回 401）：_card_red_items 只印 red_items_fetch_fail 回 None 不丟例外；
        _cycle_note_staging_merge 照舊退回當下全部紅項，不擋週期。"""
        import os
        o = self._obj(cycle=self.wrong_file, wt_gc=self.wrong_file)
        with self.assertLogs("jet", level="WARNING") as cm:
            items = o._card_red_items("dev/stg/fix1")
        warned = any("red_items_fetch_fail" in x for x in cm.output)
        st = {"state": "STABILIZE", "reds": ["x"], "fix_tries": {}, "fix_cards": []}
        saved = []
        o._cycle_get = lambda: st
        o._cycle_save = lambda s: saved.append(dict(s))
        with self.assertLogs("jet", level="WARNING") as cm2:
            o._cycle_note_staging_merge(["dev/stg/fix1"], "tip")
        ok = (items is None and warned and st.get("tries_next") == ["x"] and len(saved) == 1
              and any("red_items_fetch_fail" in x for x in cm2.output))
        emit_case("RIT", "fetch_fail_warns_only", ok)
        self.assertTrue(ok, f"items={items} warned={warned} st={st} cm2={cm2.output}")

    def test_check_config_cycle_board_token_file(self):
        """check-config：cycle.board_token_file 有設時驗檔存在且非空（缺檔／空檔回 1），沒設不驗（回 0）。"""
        import contextlib
        import io
        import os
        from unittest import mock
        from jet import cli
        good = {"git": {"remote": "x"}, "cores": {"pool": "2-9"},
                "commands": {"test": ["t", "{layer}"]}}

        def run(extra):
            d = json.loads(json.dumps(good))
            if extra is not None:
                d["cycle"] = {"board_token_file": extra}
            p = os.path.join(self.t.name, "jet.json")
            with open(p, "w", encoding="utf-8") as f:
                json.dump(d, f)
            err = io.StringIO()
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop(config.BASE_ENV, None)
                with contextlib.redirect_stderr(err):
                    rc = cli.main(["check-config", p])
            return rc, err.getvalue()

        missing = os.path.join(self.t.name, "nope.txt")
        empty = self._tokfile("empty.txt", "")
        rc_missing, err_missing = run(missing)
        rc_empty, err_empty = run(empty)
        rc_ok, _e1 = run(self.read_file)
        rc_unset, _e2 = run(None)
        self.assertEqual(config.parse(dict(good, cycle={"board_token_file": self.read_file})).cycle_board_token_file,
                         self.read_file)
        self.assertEqual(config.parse(good).cycle_board_token_file, "")
        ok = (rc_missing == 1 and "cycle.board_token_file" in err_missing
              and rc_empty == 1 and "cycle.board_token_file" in err_empty
              and rc_ok == 0 and rc_unset == 0)
        emit_case("RIT", "check_config_board_token_file", ok)
        self.assertTrue(ok, f"missing={rc_missing}/{err_missing} empty={rc_empty}/{err_empty} ok={rc_ok} unset={rc_unset}")
