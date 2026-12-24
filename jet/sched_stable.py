"""穩定線自動前進（TOOL-STABLE-ADVANCE）：每輪背景測試結束問被測專案的閘門指令，三個條件都成立就把 stable 快轉到這一輪的提交。

閘門在被測專案裡（8+9：tools/dev/stable_gate.py check … --json），條件是：這一輪跑完、紅都在起跑名單內、區間的卡都驗收過。
排隊器只做三件事：把這一輪的逐項結果寫成摘要檔交給閘門、照閘門的結論決定推不推、把結果發給看板（`stable_advance` 事件）。
開關 policy.stable_advance：
  "off"（預設）什麼都不做；
  "dry" 照問照發事件，該推的時候只印 `STABLE_ADVANCE would_push=<sha>`，不推；
  "push" 才真的 `git push origin <sha>:refs/heads/<stable>`。
只准快轉：遠端 stable 不是這一輪提交的祖先就印 `STABLE_ADVANCE refused=nonff`、不推；推的時候不帶任何 force。
這一段出任何錯都只記一筆、不影響背景循環。
"""
import json
import os
import subprocess
import tempfile
from typing import Optional

from . import store
from .sched_common import log

STABLE_GATE_TIMEOUT_S = 120
STABLE_TEXT_MAX = 300
STABLE_CARDS_MAX = 60


class StableMixin:
    def _stable_step(self, sha, res, summ=None, run_id=None) -> None:
        mode = getattr(self.cfg, "stable_advance", "off")
        if (getattr(self.cfg, "cycle_mode", "off") or "off") != "off":
            return                                          # TOOL-STAGING-CYCLE：週期開著時 stable 只由週期推（sched_cycle.py）
        if mode == "off" or not getattr(self.cfg, "stable_gate_cmd", None):
            return
        try:
            self._stable_try(mode, sha, res, summ or {}, run_id)
        except Exception as e:                              # 穩定線壞了不能拖垮背景循環
            log.error("STABLE_ADVANCE error=%r", e)
            self._note_error("穩定線", f"自動前進失敗（不影響測試）：{type(e).__name__}: {str(e)[:200]}")

    def _stable_summary(self, sha, res, summ, run_id) -> dict:
        """這一輪的摘要：逐項 pass／fail＋失敗原行。逾時、機器問題、被取消的輪次 finished=False（沒跑完不算一輪）。"""
        items, seen = [], set()
        for it in getattr(res, "item_results", None) or []:
            name = it.get("result_name") or it.get("item")
            if not name or name in seen:
                continue
            seen.add(name)
            items.append({"item": name, "status": it.get("status"), "line": str(summ.get(name) or "")[:STABLE_TEXT_MAX]})
        for name in res.failed_items or []:                 # 逐項結果沒帶到的紅項也要算紅
            if name not in seen:
                seen.add(name)
                items.append({"item": name, "status": "fail", "line": str(summ.get(name) or "")[:STABLE_TEXT_MAX]})
        return {"commit": sha, "finished": res.status in ("pass", "fail"), "round": f"baseline#{run_id}" if run_id else "baseline",
                "items": items}

    def _stable_gate(self, sha, stable_sha, summary, extra=()) -> dict:
        runner = getattr(self, "stable_runner", None)       # 測試用：直接給結論
        if runner is not None:
            return (runner(sha, stable_sha, summary, *extra) if extra else runner(sha, stable_sha, summary)) or {}
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False)
            path = f.name
        try:
            argv = [a.replace("{sha}", sha).replace("{stable}", stable_sha).replace("{results}", path)
                    for a in self.cfg.stable_gate_cmd] + list(extra)
            out = subprocess.run(argv, capture_output=True, text=True, timeout=STABLE_GATE_TIMEOUT_S, cwd=self._classify_dir())
            if out.returncode != 0:
                return {"ok": False, "error": f"閘門指令回傳碼 {out.returncode}：{(out.stderr or out.stdout).strip()[:200]}"}
            d = json.loads(out.stdout)
            return d if isinstance(d, dict) else {"ok": False, "error": "閘門指令沒回物件"}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {str(e)[:200]}"}
        finally:
            os.unlink(path)

    def _stable_try(self, mode, sha, res, summ, run_id) -> None:
        branch = getattr(self.cfg, "stable_branch", "stable")
        cur = self.repo.branch_sha(branch)
        if not cur:
            self._stable_emit("refused", sha, None, {"error": f"遠端沒有 {branch} 分支（第一次要人手動開）"}, "nostable")
            return
        if cur == sha:
            return                                          # 已經在這一輪的提交上
        g = self._stable_gate(sha, cur, self._stable_summary(sha, res, summ, run_id))
        if g.get("ok") is not True:                         # 只有明確的 True 才算過；沒回、回錯、判不出來一律不推
            self._stable_emit("hold", sha, cur, g)
            return
        if not self.repo.is_ancestor(cur, sha):
            log.warning("STABLE_ADVANCE refused=nonff stable=%s target=%s", cur[:12], sha[:12])
            self._stable_emit("refused", sha, cur, g, "nonff")
            return
        if mode != "push":
            log.info("STABLE_ADVANCE would_push=%s stable=%s", sha[:12], cur[:12])
            self._stable_emit("would_push", sha, cur, g)
            return
        self.repo.push_branch_ff(sha, branch, cur)
        log.info("STABLE_ADVANCE pushed=%s from=%s", sha[:12], cur[:12])
        store.audit(self.con, "jet", "stable-advance", {"from": cur, "to": sha, "ledger": g.get("ledger_line")})
        self._stable_emit("pushed", sha, cur, g)

    def _stable_emit(self, state, sha, cur, g: dict, refused: Optional[str] = None) -> None:
        behind = g.get("behind") if isinstance(g.get("behind"), dict) else {}
        c2 = g.get("c2") if isinstance(g.get("c2"), dict) else {}
        c3 = g.get("c3") if isinstance(g.get("c3"), dict) else {}
        blockers = [str(x) for x in (c3.get("blocked") or [])] + [str(x) for x in (c2.get("outside") or [])]
        detail = {"state": state, "target": sha, "stable_before": cur, "refused": refused,
                  "new_red": int(g.get("new_red") or 0), "unaccepted": int(g.get("unaccepted") or 0),
                  "lag_cards": int(behind.get("cards") or 0), "oldest_min": int(behind.get("oldest_min") or 0),
                  "blockers": blockers[:STABLE_CARDS_MAX], "round": g.get("round"),
                  "auto_accepted": [str(x) for x in (g.get("auto_accepted") or [])][:STABLE_CARDS_MAX],
                  "ledger_line": (str(g.get("ledger_line"))[:STABLE_TEXT_MAX] if g.get("ledger_line") else None),
                  "error": (str(g.get("error"))[:STABLE_TEXT_MAX] if g.get("error") else None)}
        text = {"pushed": f"stable 快轉到 {sha[:12]}", "would_push": f"條件成立，會把 stable 推到 {sha[:12]}（自動推沒開，只印不推）",
                "hold": f"stable 先不動：新的紅 {detail['new_red']}、沒驗收 {detail['unaccepted']}" + (f"、{detail['error']}" if detail["error"] else ""),
                "refused": f"不推：{refused}"}[state]
        detail["reason"] = text
        self._put("stable", dict(detail, at=self.clock()))
        last = store.get_meta(self.con, "stable_last", "")
        sig = json.dumps([state, sha, cur, detail["new_red"], detail["unaccepted"], blockers[:STABLE_CARDS_MAX]], ensure_ascii=False)
        if sig == last:
            return                                          # 同一個結論不重發
        store.set_meta(self.con, "stable_last", sig)
        store.emit(self.con, "stable_advance", None, detail, sha, force=True)
