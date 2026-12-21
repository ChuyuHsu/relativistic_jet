"""穩定線自動前進（jet/sched_stable.py，TOOL-STABLE-ADVANCE）：每輪結束問閘門，ok 才快轉 stable；預設關、只快轉、絕不 force。"""
import json
import os
import subprocess
import sys
import tempfile
import unittest

from jet import config, notify, store
from jet.executor import JobResult
from jet.gitops import GitError, GitRepo
from tests.test_cardflow import CF

OK = {"ok": True, "new_red": 0, "unaccepted": 0, "behind": {"cards": 2, "oldest_min": 30}, "round": "baseline#7",
      "auto_accepted": ["FIX-A"], "ledger_line": "12-21 12:00 abc baseline#7 FIX-A、FIX-B", "c2": {"outside": []}, "c3": {"blocked": []}}
HOLD = {"ok": False, "new_red": 1, "unaccepted": 1, "behind": {"cards": 3, "oldest_min": 200},
        "c2": {"outside": ["exp_flow:perf"]}, "c3": {"blocked": ["GB-EYES"]}}


class StableAdvance(CF):
    def mk_stable(self, mode="push", gate=OK, stable="s0", ancestor=True, workflow=None):
        over = {}
        if workflow is not None:
            over["workflow"] = workflow
        s = self.mk(policy={"stable_advance": mode}, commands={"test": ["t"], "stable_gate": ["gate", "{sha}", "{stable}", "{results}"]}, **over)
        self.asked, self.pushed = [], []
        self.remote_stable = [stable]

        def runner(sha, cur, summary):
            self.asked.append((sha, cur, summary))
            return gate(sha, cur, summary) if callable(gate) else gate
        s.stable_runner = runner
        self.repo.branch_sha = lambda b: self.remote_stable[0]
        self.repo.is_ancestor = lambda a, b: ancestor

        def push(sha, branch, expect):
            if self.remote_stable[0] != expect:
                raise GitError("遠端已動")
            self.pushed.append((sha, branch, expect))
            self.remote_stable[0] = sha
        self.repo.push_branch_ff = push
        return s

    def round(self, sha="m1", status="fail", failed=("ob_bot",), run_id=7):
        res = JobResult(status=status, exit_code=0, failed_items=list(failed),
                        item_results=[{"item": "j1", "result_name": "exp_flow:clear", "status": "pass"},
                                      {"item": "j2", "result_name": "ob_bot", "status": "fail"}])
        self.s._stable_step(sha, res, {"ob_bot": "RESULT FAIL ob_bot 測的店已下架"}, run_id)

    def ev(self):
        return [json.loads(e["detail"]) for e in self.events("stable_advance")]

    def test_off_by_default_does_nothing(self):
        self.mk_stable(mode="off")
        self.round()
        self.assertEqual((self.asked, self.pushed, self.ev()), ([], [], []))
        self.assertEqual(config.parse({"git": {"remote": "x"}, "paths": {"state_dir": "s"}, "cores": {"pool": "0-3"},
                                       "commands": {"test": ["t"]}}).stable_advance, "off")

    def test_ok_fast_forwards_and_reports(self):
        """目的：閘門說 ok 就把 stable 快轉到這一輪的提交，事件帶前進帳那一行與自動驗收的卡。"""
        self.mk_stable()
        self.round("m1")
        self.assertEqual(self.pushed, [("m1", "stable", "s0")])
        e = self.ev()
        self.assertEqual(len(e), 1)
        self.assertEqual((e[0]["state"], e[0]["target"], e[0]["stable_before"]), ("pushed", "m1", "s0"))
        self.assertIn("FIX-A", e[0]["ledger_line"])
        self.assertEqual(e[0]["auto_accepted"], ["FIX-A"])
        self.assertTrue(self.con.execute("SELECT 1 FROM audit WHERE action='stable-advance'").fetchone())

    def test_summary_given_to_gate_has_items_and_failed_lines(self):
        self.mk_stable()
        self.round("m1")
        sha, cur, summ = self.asked[0]
        self.assertEqual((sha, cur, summ["commit"], summ["finished"], summ["round"]), ("m1", "s0", "m1", True, "baseline#7"))
        by = {i["item"]: i for i in summ["items"]}
        self.assertEqual(by["exp_flow:clear"]["status"], "pass")
        self.assertEqual(by["ob_bot"]["status"], "fail")
        self.assertIn("已下架", by["ob_bot"]["line"])

    def test_hold_does_not_push_and_names_blockers(self):
        self.mk_stable(gate=HOLD)
        self.round("m1")
        self.assertEqual(self.pushed, [])
        e = self.ev()[0]
        self.assertEqual((e["state"], e["new_red"], e["unaccepted"], e["lag_cards"]), ("hold", 1, 1, 3))
        self.assertEqual(e["blockers"], ["GB-EYES", "exp_flow:perf"])

    def test_nonff_refused(self):
        self.mk_stable(ancestor=False)
        with self.assertLogs("jet", level="WARNING") as cm:
            self.round("m1")
        self.assertEqual(self.pushed, [])
        self.assertTrue(any("STABLE_ADVANCE refused=nonff" in ln for ln in cm.output))
        self.assertEqual((self.ev()[0]["state"], self.ev()[0]["refused"]), ("refused", "nonff"))

    def test_dry_mode_only_says_what_it_would_push(self):
        self.mk_stable(mode="dry")
        self.round("m1")
        self.assertEqual(self.pushed, [])
        self.assertEqual(self.ev()[0]["state"], "would_push")

    def test_unfinished_round_is_passed_as_not_finished(self):
        self.mk_stable(gate=lambda sha, cur, summ: dict(OK, ok=summ["finished"]))
        self.round("m1", status="timeout")
        self.assertEqual(self.pushed, [])
        self.assertFalse(self.asked[0][2]["finished"])

    def test_gate_error_or_missing_ok_never_pushes(self):
        """沒量到不算過：閘門沒回 ok、回的不是 True、整個壞掉，都不推。"""
        for gate in ({}, {"ok": "yes"}, {"ok": 1}, {"error": "壞了"}):
            self.mk_stable(gate=gate)
            self.round("m1")
            self.assertEqual(self.pushed, [], gate)
            self.assertEqual(self.ev()[0]["state"], "hold")

        def boom(sha, cur, summ):
            raise RuntimeError("閘門炸了")
        self.mk_stable(gate=boom)
        self.round("m1")                                        # 不丟例外、不推
        self.assertEqual(self.pushed, [])

    def test_no_stable_branch_refused(self):
        self.mk_stable(stable=None)
        self.round("m1")
        self.assertEqual((self.pushed, self.ev()[0]["refused"]), ([], "nostable"))

    def test_same_verdict_not_emitted_twice_and_already_there_is_noop(self):
        self.mk_stable(gate=HOLD)
        self.round("m1"); self.round("m1")
        self.assertEqual(len(self.ev()), 1)
        self.mk_stable(stable="m1")
        self.round("m1")
        self.assertEqual((self.asked, self.pushed), ([], []))

    def test_payload_fields(self):
        self.mk_stable()
        self.round("m1")
        p = notify._enrich(self.con, self.events("stable_advance")[0])
        self.assertEqual((p["state"], p["target"], p["lag_cards"]), ("pushed", "m1", 2))

    def test_config_validation(self):
        base = {"git": {"remote": "x"}, "paths": {"state_dir": "s"}, "cores": {"pool": "0-3"}, "commands": {"test": ["t"]}}
        with self.assertRaises(config.ConfigError):
            config.parse(dict(base, policy={"stable_advance": "push"}))             # 沒設閘門指令
        with self.assertRaises(config.ConfigError):
            config.parse(dict(base, policy={"stable_advance": "force"}))
        with self.assertRaises(config.ConfigError):
            config.parse(dict(base, policy={"stable_branch": "main"}))

    def _baseline_done(self, sha="m1"):
        """假裝閘門整輪跑完：回傳 (job, res)，job 帶 head_sha／run_id，res 帶逐項結果。"""
        class FakeJob:
            pass
        j = FakeJob()
        j.head_sha, j.run_id = sha, 7
        # x_extra_red 只在 failed_items、不在 item_results：驗 _stable_summary 會用 failed_items 補上這一項
        res = JobResult(status="fail", exit_code=0, failed_items=["ob_bot", "x_extra_red"],
                        item_results=[{"item": "j1", "result_name": "exp_flow:clear", "status": "pass"},
                                      {"item": "j2", "result_name": "ob_bot", "status": "fail"}])
        return j, res

    def test_stable_after_round_round_on_defers_until_round_finish(self):
        """目的（TOOL-JET-STABLE-AFTER-ROUND）：一輪接一輪開時，閘門完不判穩定線（stable_runner 0 次、結果存 pending），
        整輪摘要寫完（_round_finish）後才判 1 次、sha 相同，判完 pending 清掉。"""
        wf = {"mode": "direct_merge", "loop": {"enabled": True, "continuous": True}}
        s = self.mk_stable(workflow=wf)
        self.assertTrue(s._round_on())
        # 閘門報告檔＋runs 列：讓 _on_baseline 真的讀到 summ（兩項紅的原行），不是空 dict
        os.makedirs(self.cfg.state_dir, exist_ok=True)
        rp_path = os.path.join(self.cfg.state_dir, "report7.json")
        with open(rp_path, "w", encoding="utf-8") as f:
            json.dump({"items": [{"id": "ob_bot", "status": "fail", "summary": "RESULT FAIL ob_bot 測的店已下架"},
                                 {"id": "x_extra_red", "status": "fail", "summary": "RESULT FAIL x_extra_red 附加紅項原行"}]}, f)
        self.con.execute("INSERT INTO runs(id,kind,layer,commit_sha,status,report_path) VALUES(7,'baseline','gate','m1','fail',?)", (rp_path,))
        # spy 包住 _stable_step：記下 _stable_after_round 餵進去的實參，再照常呼叫原函式（stable_runner 照樣會被叫）
        seen = []
        orig_step = s._stable_step

        def spy(sha, res, summ=None, run_id=None):
            seen.append((sha, res, summ, run_id))
            return orig_step(sha, res, summ, run_id)
        s._stable_step = spy
        j, res = self._baseline_done("m1")
        s._on_baseline(j, res)                                    # 閘門完：還不判
        self.assertEqual(self.asked, [])
        self.assertEqual(seen, [])
        pend = json.loads(store.get_meta(self.con, "stable_pending") or "null")
        self.assertEqual((pend["sha"], pend["status"], pend["failed_items"], pend["run_id"]), ("m1", "fail", ["ob_bot", "x_extra_red"], 7))
        self.assertEqual(pend["item_results"], res.item_results)
        self.assertEqual(pend["summ"], {"ob_bot": "RESULT FAIL ob_bot 測的店已下架", "x_extra_red": "RESULT FAIL x_extra_red 附加紅項原行"})
        s._round_finish({"sha": "m1", "started_at": self.t[0], "batch": 1})   # 摘要寫完：才判一次
        self.assertEqual(len(self.asked), 1)
        self.assertEqual(self.asked[0][0], "m1")
        # _stable_after_round 餵進 _stable_step 的五欄都與閘門完存下的一致（改壞任一欄這裡就紅）
        self.assertEqual(len(seen), 1)
        step_sha, step_res, step_summ, step_run = seen[0]
        self.assertEqual(step_sha, "m1")
        self.assertEqual((step_res.status, step_res.failed_items, step_res.item_results), ("fail", ["ob_bot", "x_extra_red"], res.item_results))
        self.assertEqual(step_summ, pend["summ"])
        self.assertEqual(step_run, 7)
        # 再往下：_stable_summary 真的吃到這些欄位（item_results 兩項＋failed_items 補上 x_extra_red、原行來自 summ、finished／round 來自 status／run_id）
        gate_summ = self.asked[0][2]
        self.assertEqual((gate_summ["commit"], gate_summ["finished"], gate_summ["round"]), ("m1", True, "baseline#7"))
        by = {i["item"]: i for i in gate_summ["items"]}
        self.assertEqual(by["exp_flow:clear"], {"item": "exp_flow:clear", "status": "pass", "line": ""})
        self.assertEqual(by["ob_bot"]["line"], "RESULT FAIL ob_bot 測的店已下架")
        self.assertEqual(by["x_extra_red"], {"item": "x_extra_red", "status": "fail", "line": "RESULT FAIL x_extra_red 附加紅項原行"})
        self.assertEqual(store.get_meta(self.con, "stable_pending"), "")

    def test_stable_round_off_calls_immediately(self):
        """目的（TOOL-JET-STABLE-AFTER-ROUND）：一輪接一輪關時維持原行為，閘門完馬上判 1 次、sha 相同，不留 pending。"""
        wf = {"mode": "direct_merge", "loop": {"enabled": True, "continuous": False}}
        s = self.mk_stable(workflow=wf)
        self.assertFalse(s._round_on())
        j, res = self._baseline_done("m1")
        s._on_baseline(j, res)
        self.assertEqual(len(self.asked), 1)
        self.assertEqual(self.asked[0][0], "m1")
        self.assertFalse(store.get_meta(self.con, "stable_pending"))


class RealGit(unittest.TestCase):
    """真的 git：只快轉。印 SG_PUSH 給驗收表讀。"""

    def git(self, cwd, *a):
        return subprocess.run(["git", "-C", cwd, "-c", "user.name=t", "-c", "user.email=t@t"] + list(a),
                              check=True, capture_output=True, text=True).stdout.strip()

    def test_ff_pushes_and_nonff_is_refused(self):
        d = tempfile.mkdtemp()
        origin, work = os.path.join(d, "origin.git"), os.path.join(d, "w")
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", origin], check=True)
        subprocess.run(["git", "clone", "-q", origin, work], check=True, capture_output=True)
        self.git(work, "checkout", "-q", "-b", "main")
        open(os.path.join(work, "a"), "w").write("1")
        self.git(work, "add", "-A"); self.git(work, "commit", "-q", "-m", "c1")
        c1 = self.git(work, "rev-parse", "HEAD")
        open(os.path.join(work, "a"), "w").write("2")
        self.git(work, "commit", "-q", "-am", "c2")
        c2 = self.git(work, "rev-parse", "HEAD")
        self.git(work, "push", "-q", "origin", "main", f"{c1}:refs/heads/stable")
        self.git(work, "checkout", "-q", "-b", "side", c1)
        open(os.path.join(work, "b"), "w").write("x")
        self.git(work, "add", "-A"); self.git(work, "commit", "-q", "-m", "side")
        side = self.git(work, "rev-parse", "HEAD")
        self.git(work, "push", "-q", "origin", "side")
        repo = GitRepo(origin, os.path.join(d, "jetwork"), main="main", branch_patterns=["side"])
        repo.sync() if hasattr(repo, "sync") else None
        if hasattr(repo, "fetch"):
            repo.fetch()
        self.assertEqual(repo.branch_sha("stable"), c1)
        repo.push_branch_ff(c2, "stable", c1)                       # 快轉：推得上
        ff = repo.branch_sha("stable") == c2
        refused = 0
        try:
            repo.push_branch_ff(side, "stable", c2)                 # side 不是 c2 的後代：不推
        except GitError:
            refused = 1
        with self.assertRaises(GitError):
            repo.push_branch_ff(c2, "stable", c1)                   # 遠端已經不是預期的頭
        with self.assertRaises(GitError):
            repo.push_branch_ff(c2, "main", c2)                     # 不准拿來推主線
        self.assertEqual(repo.branch_sha("stable"), c2)
        print(f"\nSG_PUSH ff={1 if ff else 0} nonff_refused={refused}")
        self.assertTrue(ff and refused == 1)


if __name__ == "__main__":
    unittest.main()
