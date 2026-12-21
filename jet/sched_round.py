"""TOOL-ROUND-HEAVY：輪次（背景整輪＋該頭所有 extra）一輪接一輪、防餓死、每輪摘要。

一輪＝對某個 main 頭跑閘門層（baseline）＋背景整輪跑完後排的所有 extra（workflow.loop.extra，TOOL-BG-FULL-NET）。
- 一輪接一輪（workflow.loop.continuous）：上一輪（閘門＋extra）全部完成、main 已換頭、沒有待合卡，就馬上用當下頭開下一輪；
  不等 interval_s、同頭不重跑（閘門與 extra 都不重跑同頭）。
- 合入優先照舊：有待合卡（放行的待自測、自測中、自測綠、排隊中）時不開新一輪。
- 防餓死（force_after_cards／force_after_s）：距上一輪開跑已合入 ≥N 張卡、或已過 S 秒，下一個空檔一定開一輪，不再讓位：
  背景整輪升 normal（照 _loop_elevated_kinds 既有機制暫停派新自測、等正在跑的自測讓出核），印 ROUND_FORCED。
  extra 永遠是 background(3)，不跟著升。
- 每輪摘要：閘門＋該頭所有 extra 都完成才寫 state_dir/rounds/<sha>.json，紅項（fail／known／timeout）帶原行（≤5 行），送看板 item_results（source round），
  印 ROUND_DONE 與 ROUND_LEN，/api/perf 收 kind=round。非文件層至少一項有量到，否則整輪記紅（沒量到不算過）。
  綠輪＝閘門沒有 fail／timeout（known 不擋、red= 照實寫 known）；round_green_sha 只給第二批 det 當 JET_ROUND_PREV_GREEN 基準。
"""
import json
import os
import time
from typing import Dict, List, Optional

from . import executor, store
from . import item_results as _item_results
from .sched_common import S, log

ROUND_FAIL_LINES = 5
ROUND_SOURCE = "round"


class RoundMixin:
    # ---------- 開輪條件 ----------
    def _round_on(self) -> bool:
        return bool(getattr(self.cfg, "loop_continuous", False)) and self.cfg.workflow_mode == "direct_merge" \
            and self.cfg.loop_enabled

    def _round_pending_cards(self) -> bool:
        """有待合卡：放行的待自測、自測中、自測綠、排隊中（合入優先，照舊）。純文件分支不算。"""
        for st in (S.SELFTESTING.value, S.SELFTEST_GREEN.value, S.QUEUED.value):
            if any(not self._direct_docs(r) for r in store.list_branches(self.con, st)):
                return True
        for r in store.list_branches(self.con, S.PENDING.value):
            if not self._direct_docs(r) and self._approved(r):
                return True
        return False

    def _round_open(self) -> Optional[dict]:
        """還沒寫摘要的這一輪（沒有回 None）。"""
        try:
            d = json.loads(store.get_meta(self.con, "round_open") or "null")
        except ValueError:
            return None
        return d if isinstance(d, dict) and d.get("sha") else None

    def _round_force_reason(self) -> Optional[dict]:
        """防餓死：距上一輪開跑合入張數或分鐘數到了上限就回 {reason, n, mins}；沒到回 None。"""
        try:
            last = json.loads(store.get_meta(self.con, "round_last") or "null") or {}
        except ValueError:
            last = {}
        if not last.get("started_at"):
            return None
        n = int(last.get("cards", 0) or 0)
        secs = self.clock() - float(last["started_at"])
        mins = int(secs // 60)
        nc, ns = self.cfg.loop_force_after_cards, self.cfg.loop_force_after_s
        if nc and n >= nc:
            return {"reason": "cards", "n": n, "mins": mins}
        if ns and secs >= ns:
            return {"reason": "time", "n": n, "mins": mins}
        return None

    def _round_may_start(self, main: str) -> bool:
        """一輪接一輪：main 這個頭現在可以開新一輪嗎（呼叫端已確認 main 還沒測過）。"""
        op = self._round_open()
        if op is not None:
            return op["sha"] == main                     # 這一輪自己的閘門沒跑成（infra／換版）：同頭重排；否則等這輪 extra 跑完
        if self._round_force_reason() is not None:
            return True                                  # 防餓死：不再讓位
        return not self._round_pending_cards()

    def _round_force_due(self) -> bool:
        """這一刻防餓死生效、而且有新頭可測（給 _loop_elevated_kinds 升 baseline 用）。"""
        if not self._round_on() or self._round_open() is not None:
            return False
        if store.get_meta(self.con, "loop_tested") == self.main:
            return False
        return self._round_force_reason() is not None

    def _round_note_merge(self, n: int = 1):
        """合入一張卡：記進「距上一輪開跑合入幾張」。"""
        try:
            last = json.loads(store.get_meta(self.con, "round_last") or "null") or {}
        except ValueError:
            last = {}
        if not last.get("started_at"):
            return
        last["cards"] = int(last.get("cards", 0) or 0) + n
        store.set_meta(self.con, "round_last", json.dumps(last))

    def _round_started(self, sha: str):
        """閘門開跑＝一輪開始：記開跑時間、歸零合入張數；防餓死開的印 ROUND_FORCED。同一輪閘門重排不算新的一輪。"""
        op = self._round_open()
        if op is not None and op["sha"] == sha:
            return
        f = self._round_force_reason()
        if f is not None:
            line = f"ROUND_FORCED reason={f['reason']} n={f['n']} mins={f['mins']}"
            log.info(line)
            store.add_info_event(self.con, "round_forced", None, line)
        now = self.clock()
        store.set_meta(self.con, "round_last", json.dumps({"sha": sha, "started_at": now, "cards": 0}))
        store.set_meta(self.con, "round_open", json.dumps({"sha": sha, "started_at": now, "batch": self._round_batch()}))

    def _round_batch(self) -> int:
        """這一輪帶到第幾批 extra：有開著的第二批就是 2，否則 1。"""
        specs = self._extra_specs() if hasattr(self, "_extra_specs") else []
        return 2 if any(int(s.get("batch", 1) or 1) == 2 for s in specs) else 1

    # ---------- 收輪 ----------
    def _round_step(self):
        """每 tick：這一輪的閘門與 extra 都完成就寫摘要、收輪。"""
        if not self._round_on():
            return
        op = self._round_open()
        if op is None:
            return
        sha = op["sha"]
        if store.get_meta(self.con, "loop_tested") != sha:
            if self.main != sha and not any(j.kind == "baseline" for j in self.jobs.values()):
                store.set_meta(self.con, "round_open", "")   # 閘門沒跑成（infra／換版）而 main 已換頭：放掉這輪，下一輪測新頭，不卡死
            return
        if any(j.kind == "baseline" and j.head_sha == sha for j in self.jobs.values()):
            return
        if not self._extra_done(sha):
            return
        self._round_finish(op)

    def _round_gate_run(self, sha: str):
        return self.con.execute("SELECT id, status, report_path, log_path, started_at, finished_at FROM runs "
                                "WHERE kind='baseline' AND commit_sha=? AND status IN ('pass','fail','timeout') "
                                "ORDER BY id DESC LIMIT 1", (sha,)).fetchone()

    def _round_gate_entry(self, sha: str) -> dict:
        r = self._round_gate_run(sha)
        if r is None:
            return {"name": "gate", "verdict": "missing", "fail_lines": [], "measured": 0}
        items, measured = [], 0
        try:
            with open(r["report_path"], encoding="utf-8") as f:
                items = json.load(f).get("items") or []
            measured = sum(1 for it in items if it.get("status") in ("pass", "fail", "timeout"))
        except (OSError, ValueError, TypeError, AttributeError):
            pass
        # 紅項全撈：fail（新紅）、known（最近五輪紅過的已知紅）、timeout（逐項逾時）。
        # 只撈 fail 會讓全是 known／timeout 的閘門紅摘要只剩 red=gate、沒有項目名與原行（審查退回第 1 點）。
        rows = list(self.con.execute(
            "SELECT item_id, status, summary FROM run_items WHERE run_id=? "
            "AND status IN ('fail','known','timeout') ORDER BY item_id", (r["id"],)))
        has_fail = any(str(x["status"]) == "fail" for x in rows)
        has_timeout = r["status"] == "timeout" or any(str(x["status"]) == "timeout" for x in rows)
        has_known = any(str(x["status"]) == "known" for x in rows)
        sums = executor.read_report_summaries(r["report_path"]) if r["report_path"] else {}
        lines = []
        for x in rows:
            it = str(x["item_id"])
            summ = str(x["summary"] or "").strip() or str(sums.get(it) or "").strip()
            if not summ and r["log_path"]:
                summ = executor.failure_excerpt(r["log_path"], it) or ""
            first = summ.splitlines()[0].strip() if summ.strip() else ""
            lines.append((it + " " + first if first else it).strip())
            if len(lines) >= ROUND_FAIL_LINES:
                break
        # 綠輪定義（Opus High 補裁）：閘門沒有 fail、沒有 timeout 就是綠輪，known 不擋（verdict 仍記 known_red、原行照列）。
        verdict = "red" if has_fail or has_timeout else ("known_red" if has_known else ("pass" if r["status"] == "pass" else "red"))
        return {"name": "gate", "verdict": verdict, "fail_lines": lines, "measured": measured,
                "wall_s": round(float(r["finished_at"] or 0) - float(r["started_at"] or 0), 1) if r["finished_at"] else None}

    def _extra_results(self, sha: str) -> List[dict]:
        """這個頭各加項的結果（TOOL-BG-FULL-NET 的 meta bg_extra_last）：每項 {name, verdict, fail_lines, measured}。
        紅項原行從該次 run 的 log 抽（executor.failure_excerpt），最多 ROUND_FAIL_LINES 行。"""
        try:
            last = json.loads(store.get_meta(self.con, "bg_extra_last") or "{}") or {}
        except ValueError:
            last = {}
        out = []
        for e in self._extra_specs():
            k = e["kind"]
            name = e["only"][0] if e.get("per_job") else k
            rec = last.get(k) if isinstance(last.get(k), dict) else None
            if rec is None or rec.get("sha") != sha:
                out.append({"name": name, "verdict": "missing", "fail_lines": [], "measured": 0})
                continue
            r = self.con.execute("SELECT log_path, report_path FROM runs WHERE id=?", (rec.get("run_id"),)).fetchone()
            measured = 0
            try:
                with open(r["report_path"], encoding="utf-8") as f:
                    measured = sum(1 for it in (json.load(f).get("items") or []) if it.get("status") in ("pass", "fail", "timeout"))
            except (OSError, ValueError, TypeError, AttributeError, KeyError):
                pass
            lines: List[str] = []
            if rec.get("status") != "pass":
                for it in (rec.get("failed_items") or [rec.get("status") or "?"]):
                    ex = executor.failure_excerpt(r["log_path"], it) if r and r["log_path"] else ""
                    for ln in (ex.splitlines() or [str(it)]):
                        if ln.strip() and len(lines) < ROUND_FAIL_LINES:
                            lines.append(ln.strip())
            out.append({"name": name, "verdict": "pass" if rec.get("status") == "pass" else "red",
                        "fail_lines": lines, "measured": measured})
        return out

    def _round_finish(self, op: dict):
        sha = op["sha"]
        now = self.clock()
        gate = self._round_gate_entry(sha)
        extras: List[dict] = list(self._extra_results(sha))
        jobs = [gate] + extras
        measured = sum(int(j.get("measured", 0) or 0) for j in jobs)
        # 綠輪定義（Opus High 補裁）：閘門層沒有 fail、沒有 timeout（gate verdict 是 pass 或 known_red）
        # 就算綠，known 只在摘要照列、不擋 round_green_sha；red 欄照實寫 known（不用 gate／- 蓋掉）。
        # extra 紅／缺與 unmeasured 照舊擋綠輪（沒量到不算過）。
        def _red_label(j: dict) -> str:
            return "known" if j.get("verdict") == "known_red" else str(j["name"])

        red = [_red_label(j) for j in jobs if j.get("verdict") not in ("pass",)]
        blocking = [str(j["name"]) for j in jobs if j.get("verdict") not in ("pass", "known_red")]
        unmeasured = measured == 0
        if unmeasured and "unmeasured" not in red:
            red.append("unmeasured")
            blocking.append("unmeasured")
        green_round = not blocking
        started = float(op.get("started_at") or now)
        gate_s = gate.get("wall_s") or 0.0
        total_s = round(now - started, 1)
        extra_s = round(max(0.0, total_s - float(gate_s or 0)), 1)
        summary = {"sha": sha, "batch": int(op.get("batch", 1) or 1), "started_at": started, "finished_at": now,
                   "gate_s": gate_s, "extra_s": extra_s, "total_s": total_s, "measured": measured,
                   "unmeasured": unmeasured, "red": red,
                   "jobs": [{"name": j["name"], "verdict": j.get("verdict"), "fail_lines": list(j.get("fail_lines") or [])[:ROUND_FAIL_LINES]}
                            for j in jobs]}
        try:
            d = os.path.join(self.cfg.state_dir, "rounds")
            os.makedirs(d, exist_ok=True)
            tmp = os.path.join(d, f".{sha}.json.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(summary, f, ensure_ascii=False, indent=1)
            os.replace(tmp, os.path.join(d, f"{sha}.json"))
        except OSError as e:
            log.warning("寫每輪摘要失敗：%r", e)
        done = f"ROUND_DONE sha={sha} gate_s={gate_s} extra_s={extra_s} total_s={total_s} red={','.join(red) or '-'}"
        ln = f"ROUND_LEN batch={summary['batch']} total_s={total_s}"
        log.info(done)
        log.info(ln)
        store.add_info_event(self.con, "round_done", None, done)
        store.emit(self.con, "loop_perf", None, {"main_sha": sha, "perf": {
            "kind": "round", "result": "green" if green_round else "red", "wall_s": total_s, "batch": summary["batch"],
            "gate_s": gate_s, "extra_s": extra_s, "items": len(jobs)}, "detail": ln}, force=True)
        self._round_post(summary)
        store.set_meta(self.con, "round_open", "")
        if green_round:
            store.set_meta(self.con, "round_green_sha", sha)      # 下一輪第二批 det 逐格比對的舊版（上一個綠輪的提交，JET_ROUND_PREV_GREEN）
        store.set_meta(self.con, "round_last_summary", json.dumps({"sha": sha, "red": red, "total_s": total_s}))
        self._stable_after_round(sha)      # 摘要已寫完、ROUND_DONE 已印才判穩定線（閘門要讀 rounds/<sha>.json 的整輪結果）

    def _stable_after_round(self, sha: str):
        """TOOL-JET-STABLE-AFTER-ROUND：整輪摘要寫完後補判穩定線。

        _on_baseline 在一輪接一輪時把閘門結果存進 meta stable_pending；這裡 pending 的 sha
        對上剛寫完摘要的這輪才用存的結果呼叫一次 _stable_step，呼叫後清掉；對不上（main 已換頭、
        那輪被放掉）不呼叫、直接清掉。沒有 pending 就不做事（關閉一輪接一輪時的路徑不會走到這裡存東西）。
        """
        raw = store.get_meta(self.con, "stable_pending")
        if not raw:
            return
        try:
            pend = json.loads(raw)
        except ValueError:
            pend = None
        if isinstance(pend, dict) and pend.get("sha") == sha:
            res = executor.JobResult(status=pend.get("status") or "fail", exit_code=0,
                                     failed_items=list(pend.get("failed_items") or ()),
                                     item_results=list(pend.get("item_results") or ()))
            self._stable_step(sha, res, pend.get("summ") or {}, pend.get("run_id"))
        store.set_meta(self.con, "stable_pending", "")

    def _round_post(self, summary: dict):
        """每輪摘要的紅項送看板 item_results（source round）；送不出去只印一行，不影響調度。"""
        try:
            at_ms = int(self.clock() * 1000)
            rows = [{"item": j["name"], "result_name": j["name"], "dep_key": "", "branch": getattr(self.cfg, "main_branch", "main") or "main",
                     "commit_sha": summary["sha"], "status": "pass" if j["verdict"] == "pass" else "fail",
                     "source": ROUND_SOURCE, "job_id": None, "created_at": at_ms} for j in summary["jobs"]]
            if summary.get("unmeasured"):
                rows.append({"item": "unmeasured", "result_name": "unmeasured", "dep_key": "", "branch": rows[0]["branch"],
                             "commit_sha": summary["sha"], "status": "fail", "source": ROUND_SOURCE, "job_id": None,
                             "created_at": at_ms})
            base, token_file = _item_results.board_destination(self.cfg)
            if not base:
                return
            sender = getattr(self, "_item_sender", None)
            if sender is None:
                sender = self._item_sender = _item_results.ItemResultsSender()
            sender.submit(rows, base, token_file, poster=getattr(self, "item_results_poster", None))
        except Exception as e:
            log.warning("ROUND item_results post_fail why=%s", " ".join(str(e).split())[:200])
