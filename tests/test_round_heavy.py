"""TOOL-ROUND-HEAVY：輪次一輪接一輪、防餓死、每輪摘要、沒量到不算過（假執行器，不開真測試）。
印驗收行 RH_*（規格 docs/handoff/20_暫停交接_1214/cards/工具_輪次加重測試.md，8+9 庫）。"""
import json
import os
import unittest

from jet import store
from tests.fakes import FakeExecutor
from tests.test_scheduler import Base as SchedBase

WF = {"mode": "direct_merge", "loop": {"enabled": True, "continuous": True, "interval_s": 1800,
                                        "force_after_cards": 3, "force_after_s": 2700}}


class ReportingExecutor(FakeExecutor):
    """跑完寫一份報告（items 照設定：預設一項 pass），每輪摘要才讀得到量到幾項。"""
    items = None

    def poll(self, h):
        r = super().poll(h)
        if r is not None and getattr(h.job, "report_path", None):
            os.makedirs(os.path.dirname(h.job.report_path), exist_ok=True)
            its = self.items if self.items is not None else (
                [{"id": x, "status": "fail", "summary": "斷言失敗 " + x} for x in (r.failed_items or [])]
                or [{"id": "u_core", "status": "pass"}])
            with open(h.job.report_path, "w", encoding="utf-8") as f:
                json.dump({"schema": 1, "items": its}, f)
        return r


class RoundBase(SchedBase):
    def mk3(self, extra_done=True, extra_results=()):
        s = self.mk(workflow=WF)
        self.ex = ReportingExecutor(self.repo)
        s.executor = self.ex
        self.now = [1000.0]
        s.clock = lambda: self.now[0]
        self.extra = {"done": extra_done, "results": list(extra_results)}
        s._extra_done = lambda sha: self.extra["done"]
        s._extra_results = lambda sha: list(self.extra["results"])
        s._extra_specs = lambda: []
        return s

    def baselines(self):
        return [r[0] for r in self.con.execute("SELECT commit_sha FROM runs WHERE kind='baseline' ORDER BY id")]

    def finish_round(self):
        """跑到這一輪閘門跑完、摘要寫完。"""
        for _ in range(5):
            self.s._collect()
            self.s._round_step()
            if store.get_meta(self.con, "round_open") in (None, ""):
                return
        self.fail("這一輪沒收")

    def move_main(self, sha):
        self.repo.main = sha
        self.s.main = sha

    def add_pending(self, name):
        self.con.execute("INSERT INTO branches(name, head_sha, content_id, state, docs_only, updated_at) VALUES(?,?,?,?,0,1)",
                         (name, "sha_" + name, "cid_" + name, "selftesting"))

    def summary(self, sha):
        p = os.path.join(self.cfg.state_dir, "rounds", f"{sha}.json")
        if not os.path.exists(p):
            return None
        with open(p, encoding="utf-8") as f:
            return json.load(f)

    def infos(self, kind):
        return [r[0] for r in self.con.execute("SELECT detail FROM events WHERE kind=? ORDER BY id", (kind,))]


class ContinuousTest(RoundBase):
    def test_continuous(self):
        s = self.mk3()
        s.main = self.repo.main
        s._loop_step()
        self.assertEqual(self.baselines(), ["m0"])
        self.finish_round()
        # ① main 沒換頭：同頭不重跑（就算 interval_s 到了）
        self.now[0] += 1900                                              # 過了 interval_s（1800）、還沒到防餓死（2700）
        s._loop_step()
        same_head_ok = self.baselines() == ["m0"]
        # ② main 換頭、有待合卡（自測中）：不開
        self.move_main("m1")
        self.add_pending("a")
        s._loop_step()
        pending_ok = self.baselines() == ["m0"]
        # ③ 待合卡走了：馬上用當下頭開（不等 interval_s）
        self.con.execute("UPDATE branches SET state='merged' WHERE name='a'")
        self.now[0] += 1
        s._loop_step()
        start_ok = self.baselines() == ["m0", "m1"]
        ok = int(same_head_ok and pending_ok and start_ok)
        print(f"\nRH_CONTINUOUS ok={ok} same_head={int(same_head_ok)} pending={int(pending_ok)} start={int(start_ok)}")
        self.assertEqual(ok, 1)

    def test_next_round_waits_for_extras(self):
        s = self.mk3(extra_done=False)
        s.main = self.repo.main
        s._loop_step()
        s._collect()
        s._round_step()
        self.assertTrue(store.get_meta(self.con, "round_open"))       # 閘門完了、extra 沒完：這輪還開著
        self.move_main("m1")
        s._loop_step()
        self.assertEqual(self.baselines(), ["m0"])                      # 不開下一輪
        self.extra["done"] = True
        s._round_step()
        s._loop_step()
        self.assertEqual(self.baselines(), ["m0", "m1"])


class SummaryTest(RoundBase):
    def test_summary_written_only_when_all_done(self):
        red_line = "RESULT FAIL round_player_s203_seg3 clear | PLAYER_RUN seed=203 seg=3 result=FAIL clear"
        s = self.mk3(extra_done=False, extra_results=[
            {"name": "x_round_player_203", "verdict": "red", "fail_lines": [red_line] * 7, "measured": 2},
            {"name": "x_shop_net4p_exp_flow", "verdict": "pass", "fail_lines": [], "measured": 1}])
        s.main = self.repo.main
        s._loop_step()
        s._collect()
        s._round_step()
        early = self.summary("m0") is None                               # extra 還沒完：不寫
        self.extra["done"] = True
        s._round_step()
        sm = self.summary("m0")
        names = [j["name"] for j in sm["jobs"]] if sm else []
        p = next((j for j in sm["jobs"] if j["name"] == "x_round_player_203"), {}) if sm else {}
        done = self.infos("round_done")
        perf = [json.loads(r[0]) for r in self.con.execute("SELECT detail FROM events WHERE kind='loop_perf'")]
        ok = int(early and sm is not None and names == ["gate", "x_round_player_203", "x_shop_net4p_exp_flow"]
                 and p.get("fail_lines") == [red_line] * 5 and sm["red"] == ["x_round_player_203"]
                 and bool(done) and done[-1].startswith("ROUND_DONE sha=m0 gate_s=") and "red=x_round_player_203" in done[-1]
                 and any((e.get("perf") or {}).get("kind") == "round" for e in perf))
        print(f"\nRH_SUMMARY ok={ok}")
        print([d for d in done][-1] if done else "ROUND_DONE （沒有）")
        print("ROUND_LEN batch=%s total_s=%s" % (sm["batch"], sm["total_s"]) if sm else "ROUND_LEN （沒有）")
        self.assertEqual(ok, 1)

    def _gate_round_with_items(self, main_red, rows, run_status=None):
        """閘門跑完後把分類寫進 run_items（known／fail／timeout）、再收輪，回 (summary, gate)。"""
        s = self.mk3()
        self.repo.main_red = set(main_red)
        s.main = self.repo.main
        s._loop_step()
        s._collect()
        run = self.con.execute("SELECT id FROM runs WHERE kind='baseline' AND commit_sha='m0' "
                               "ORDER BY id DESC LIMIT 1").fetchone()
        self.assertIsNotNone(run)
        for item_id, status, summary in rows:
            self.con.execute("INSERT OR REPLACE INTO run_items(run_id,item_id,status,summary) VALUES(?,?,?,?)",
                             (run["id"], item_id, status, summary))
        if run_status:
            self.con.execute("UPDATE runs SET status=? WHERE id=?", (run_status, run["id"]))
        store.set_meta(self.con, "round_green_sha", "m_prev")          # 哨兵：看得到底有沒有前進
        s._round_step()
        sm = self.summary("m0")
        gate = next((j for j in sm["jobs"] if j["name"] == "gate"), {}) if sm else {}
        return sm, gate

    def test_gate_known_only_is_green_with_lines(self):
        # 閘門紅全是 jet 已知紅：摘要照列項目與原行、red= 寫 known，round_green_sha 照綠輪定義前進（補裁）。
        sm, gate = self._gate_round_with_items({"k_beta", "k_alpha"},
                                               [("k_beta", "known", "已知紅原行 beta"),
                                                ("k_alpha", "known", "已知紅原行 alpha")])
        done = self.infos("round_done")
        ok = int(sm is not None and gate.get("verdict") == "known_red"
                 and gate.get("fail_lines") == ["k_alpha 已知紅原行 alpha", "k_beta 已知紅原行 beta"]
                 and sm["red"] == ["known"] and bool(done) and done[-1].endswith("red=known")
                 and store.get_meta(self.con, "round_green_sha") == "m0")
        print(f"\nRH_GATE_KNOWN ok={ok} lines={len(gate.get('fail_lines') or [])}")
        self.assertEqual(ok, 1)

    def test_gate_fail_or_timeout_not_green(self):
        # 閘門有新紅（fail）或逾時（timeout）時不是綠輪：red=gate、round_green_sha 不前進（停在哨兵）。
        sm, gate = self._gate_round_with_items({"f_alpha"}, [("f_alpha", "fail", "新紅原行 alpha")])
        done = self.infos("round_done")
        fail_ok = bool(sm and gate.get("verdict") == "red"
                       and gate.get("fail_lines") == ["f_alpha 新紅原行 alpha"]
                       and sm["red"] == ["gate"] and done and done[-1].endswith("red=gate")
                       and store.get_meta(self.con, "round_green_sha") == "m_prev")
        sm, gate = self._gate_round_with_items({"t_alpha"}, [("逾時", "timeout", "測試逾時 原行")],
                                               run_status="timeout")
        done = self.infos("round_done")
        timeout_ok = bool(sm and gate.get("verdict") == "red"
                          and gate.get("fail_lines") == ["逾時 測試逾時 原行"]
                          and sm["red"] == ["gate"] and done and done[-1].endswith("red=gate")
                          and store.get_meta(self.con, "round_green_sha") == "m_prev")
        print(f"\nRH_GATE_NOTGREEN fail={int(fail_ok)} timeout={int(timeout_ok)}")
        self.assertTrue(fail_ok and timeout_ok)

    def test_unmeasured_is_not_green(self):
        oks = 0
        for items in ([], [{"id": "a", "status": "skip"}, {"id": "b", "status": "invalid"}]):
            s = self.mk3()
            self.ex.items = items
            s.main = self.repo.main
            s._loop_step()
            self.finish_round()
            sm = self.summary("m0")
            if sm and sm["unmeasured"] and "unmeasured" in sm["red"] and sm["measured"] == 0:
                oks += 1
        print(f"\nRH_UNMEASURED ok={oks}/2")
        self.assertEqual(oks, 2)


class ForcedTest(RoundBase):
    def _starve_setup(self):
        s = self.mk3()
        s.main = self.repo.main
        s._loop_step()
        self.finish_round()                                              # 上一輪 m0 開跑於 t=1000
        self.move_main("m1")
        self.add_pending("a")                                            # 卡一直進來：一直有待合卡
        s._loop_step()
        self.assertEqual(self.baselines(), ["m0"])                       # 還沒到上限：讓位
        return s

    def test_forced(self):
        # 張數：合入第 3 張後，下一個空檔一定開
        s = self._starve_setup()
        s._round_note_merge(2)
        s._loop_step()
        before = self.baselines() == ["m0"]
        s._round_note_merge(1)
        elevated = "baseline" in s._loop_elevated_kinds()
        s._loop_step()
        cards_ok = before and elevated and self.baselines() == ["m0", "m1"] and \
            any(x.startswith("ROUND_FORCED reason=cards n=3") for x in self.infos("round_forced"))
        # 時間：假時鐘過 45 分鐘
        s2 = self._starve_setup()
        self.now[0] += 2699
        s2._loop_step()
        before2 = self.baselines() == ["m0"]
        self.now[0] += 1
        s2._loop_step()
        time_ok = before2 and self.baselines() == ["m0", "m1"] and \
            any(x.startswith("ROUND_FORCED reason=time n=0 mins=45") for x in self.infos("round_forced"))
        print(f"\nRH_FORCED cards={int(cards_ok)} time={int(time_ok)}")
        self.assertTrue(cards_ok and time_ok)


PLAYERS = [f"x_round_player_{i}" for i in range(201, 217)]
FULLNET = ["x_shop_netpair_exp_flow", "x_shop_net4p_exp_flow", "x_shop_netpair_rejoin_exp_flow", "x_round_netpair_late_exp_flow"]


def extra_cfg(batch2_on=False):
    b2 = [{"kind": "det", "batch": 2, "enabled": batch2_on, "cores": 1, "timeout_s": 7200, "only": ["x_round_det"]},
          {"kind": "wreck", "batch": 2, "enabled": batch2_on, "cores": 1, "timeout_s": 900, "only": ["x_shop_wreck_solo_exp_flow"]},
          {"kind": "perf", "batch": 2, "enabled": batch2_on, "cores": 1, "timeout_s": 2700, "only": ["x_round_perf3_exp_flow"]}]
    return [{"kind": "players", "batch": 1, "per_job": True, "cores": 1, "timeout_s": 3600, "only": PLAYERS},
            {"kind": "fullnet", "batch": 1, "per_job": True, "cores": 3, "timeout_s": 900, "only": FULLNET}] + b2


class BatchTest(SchedBase):
    """真的 workflow.loop.extra（照本庫 tools/jet/jet.json 的兩批）：閘門跑完排幾個背景工作、優先序、第二批開關。"""
    def run_round(self, batch2_on):
        from jet.leases import KIND_PRIO
        wf = dict(WF, loop=dict(WF["loop"], extra=extra_cfg(batch2_on)))
        s = self.mk(workflow=wf, cores={"pool": "0-95", "reserve_for_selftest": 4})
        s.main = self.repo.main
        s._loop_step()
        s._collect()                     # 閘門跑完 → _bg_extra_queue
        for _ in range(3):
            s._extra_step()
        jobs = [j for j in s.jobs.values() if j.kind == "bgextra"]
        groups = {}
        for j in jobs:
            groups.setdefault(j.extra_kind.split(":")[0], []).append(j)
        prios = {KIND_PRIO.get(j.kind) for j in jobs} | {3 if "bgextra" not in s._loop_elevated_kinds() else 2}
        return s, jobs, groups, prios

    def test_batch1(self):
        s, jobs, g, prios = self.run_round(False)
        only = sorted(j.handle.job.only for j in jobs)
        ok = len(g.get("players", [])) == 16 and len(g.get("fullnet", [])) == 4 and only == sorted(PLAYERS + FULLNET) \
            and all(j.handle.job.env_extra and j.handle.job.env_extra.get("JET_ROUND_SHA") == "m0" for j in jobs)
        print(f"\nRH_BATCH1 jobs={len(jobs) if ok else 0} prio={'/'.join(map(str, sorted(prios)))}")
        self.assertTrue(ok)
        self.assertEqual(prios, {3})

    def test_batch2(self):
        _, _, g_off, _ = self.run_round(False)
        off = sum(len(g_off.get(k, [])) for k in ("det", "wreck", "perf"))
        _, _, g_on, _ = self.run_round(True)
        on = sum(len(g_on.get(k, [])) for k in ("det", "wreck", "perf"))
        print(f"\nRH_BATCH2 off_jobs={off} on_jobs={on}")
        self.assertEqual((off, on), (0, 3))


if __name__ == "__main__":
    unittest.main()
