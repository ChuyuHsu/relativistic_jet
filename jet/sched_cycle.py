"""TOOL-STAGING-CYCLE（CYCLE-STATE／ROUND-TARGET／SUBSET-RERUN／WIP-CAP）：stable 前進改成六步週期。

ACCUMULATE（累積）→ CUT（切版）→ FULL_TEST（全量）→ STABILIZE（穩定化）→ PROMOTE（推進）→ BACK_MERGE（回流）→ ACCUMULATE。

- 狀態存在 store meta `cycle_state`（JSON）：{state, staging_sha, cut_at, reds, fix_tries:{item:n}, …}。
  每次換狀態印 `CYCLE state=<新> from=<舊> sha=<9碼> why=<一句>`，發看板事件 `cycle`，叫 commands.cycle_hook。
- 切版：離上次切版 ≥ cycle.cut_every_s，或 main 領先 stable 的合入數 ≥ cycle.wip_cap。
  `git push origin <main>:refs/heads/staging`；遠端已有 staging 只准快轉，不能快轉印 `CYCLE refused=staging_nonff` 停在原狀態。
- 全量：對 staging 頭跑閘門層，工作種類 `cycle`，優先序 urgent（ROUND-TARGET）；結果不碰 main 的基準、mainred、二分。
  跑完照 commands.stable_gate 加 `--cycle` 判：ok → PROMOTE；否則 → STABILIZE，reds 記名單外的紅。
- 穩定化：dev/stg/* 修卡合進 staging（TOOL-STAGING-BRANCH）；staging 頭一變，每個紅項 fix_tries 加一，
  先跑只含 reds 的子集（種類 `cycle_subset`，SUBSET-RERUN），子集全過才回 FULL_TEST 跑全量；子集還紅留在 STABILIZE。
  同一紅項 fix_tries 到 2 還紅印 `CYCLE revert_due item=<項>` 發事件（排隊器不自己 revert）。
  超過 cycle.midsync_s 還沒推進、而且這段期間有修卡合進 staging，做一次中途回流（狀態不變）。
- 推進：stable 只准快轉到 staging 頭。
- 回流：`merge --no-ff staging` 進 main（合併提交兩個父），沒衝突照合入 main 的同一條路推；
  有衝突不解，印 `CYCLE backmerge_conflict files=<…>` 發事件，停在 BACK_MERGE，main 只收 dev/backmerge-*。
- 軟搶佔（ROUND-TARGET）：週期工作等核時，normal／background 不再發新核（自己的工作與租約都是），跑到一半的不動。
  印 `LEASE hold_low reason=urgent_waiting n=<被擋的數>`。
- WIP 上限（WIP-CAP，policy.wip_cap off／dry／on）：main 領先 stable ≥ cycle.wip_cap 時一般卡放行了也不合，
  只收修卡（dev/fix-*、dev/hotfix-*、dev/revert-*、dev/backmerge-*、dev/stg/*），印 `WIP_CAP hold card=<卡> n=<數> cap=<上限>`。
- 開關 policy.cycle：off（預設，什麼都不做）／dry（每步照算照發事件照印，不推 staging、stable、main，不擋任何合入，
  修卡也不合進 staging）／push（真推）。這一段出任何錯只記一筆，不影響背景循環。
"""
import fnmatch
import json
import os
import subprocess
from typing import Dict, List, Optional

from . import store
from .gitops import MainMoved
from .leases import PRIOS
from .sched_common import log

STATES = ("ACCUMULATE", "CUT", "FULL_TEST", "STABILIZE", "PROMOTE", "BACK_MERGE")
CYCLE_KINDS = ("cycle", "cycle_subset")
CYCLE_HOOK_TIMEOUT_S = 120
REVERT_AFTER_TRIES = 2              # 同一紅項在 staging 修這麼多次還紅就要 revert（規格定）
WIP_EXEMPT = ("dev/fix-*", "dev/hotfix-*", "dev/revert-*", "dev/backmerge-*", "dev/stg/*")
BACKMERGE_PATTERN = "dev/backmerge-*"
CYCLE_TEXT_MAX = 300
CYCLE_LIST_MAX = 60


def _s9(sha) -> str:
    return str(sha or "-")[:9]


class CycleMixin:
    # ---------- 狀態 ----------
    def _cycle_mode(self) -> str:
        return getattr(self.cfg, "cycle_mode", "off") or "off"

    def _cycle_get(self) -> dict:
        raw = store.get_meta(self.con, "cycle_state")
        if not raw:
            return {"state": "ACCUMULATE"}
        try:
            d = json.loads(raw)
        except ValueError:
            d = raw
        if isinstance(d, str):                       # 舊格式（只有狀態字串）照讀
            return {"state": d if d in STATES else "ACCUMULATE"}
        if not isinstance(d, dict) or d.get("state") not in STATES:
            return {"state": "ACCUMULATE"}
        return d

    def _cycle_save(self, st: dict) -> None:
        store.set_meta(self.con, "cycle_state", json.dumps(st, ensure_ascii=False, sort_keys=True))

    def _cycle_go(self, st: dict, new: str, why: str) -> None:
        old = st.get("state")
        st["state"] = new
        st["since"] = self.clock()
        self._cycle_save(st)
        sha = st.get("staging_sha")
        log.info("CYCLE state=%s from=%s sha=%s why=%s", new, old, _s9(sha), why)
        self._cycle_event({"kind": "state", "state": new, "from": old, "sha": sha, "why": why})

    def _cycle_event(self, ev: dict) -> None:
        """看板事件 cycle（既有事件通道）＋事件鉤子。"""
        st = self._cycle_get()
        ev = dict(ev, at=self.clock(), mode=self._cycle_mode(), staging_sha=st.get("staging_sha"),
                  reds=list(st.get("reds") or [])[:CYCLE_LIST_MAX], fix_tries=dict(st.get("fix_tries") or {}))
        try:
            store.emit(self.con, "cycle", None, ev, ev.get("sha") or st.get("staging_sha"), force=True)
        except Exception as e:
            log.warning("CYCLE emit_fail why=%r", e)
        self._cycle_log(dict(ev, rec="event"))
        self._cycle_hook(ev)

    def _cycle_log(self, rec: dict) -> None:
        """state_dir/cycle/log.jsonl 一行一筆（事件與週期單的 CPU 秒），給 8+9 tools/dev/cycle_metrics.py 算每日三個指標。"""
        try:
            d = os.path.join(self.cfg.state_dir, "cycle")
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "log.jsonl"), "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")
        except (OSError, TypeError, ValueError) as e:
            log.warning("CYCLE log_fail why=%r", e)

    def _cycle_hook(self, ev: dict) -> None:
        """commands.cycle_hook：事件 JSON 從 stdin 餵進去，逾時 120 秒；沒設跳過；出錯只記一筆。"""
        runner = getattr(self, "cycle_hook_runner", None)       # 測試用
        if runner is not None:
            try:
                runner(ev)
            except Exception as e:
                log.warning("CYCLE hook_fail why=%r", e)
            return
        cmd = getattr(self.cfg, "cycle_hook_cmd", None)
        if not cmd:
            return
        try:
            out = subprocess.run(list(cmd), input=json.dumps(ev, ensure_ascii=False), capture_output=True, text=True,
                                 timeout=CYCLE_HOOK_TIMEOUT_S, cwd=self._classify_dir())
            if out.returncode != 0:
                raise RuntimeError(f"回傳碼 {out.returncode}：{(out.stderr or out.stdout).strip()[:200]}")
        except Exception as e:
            log.warning("CYCLE hook_fail kind=%s why=%s", ev.get("kind"), str(e)[:200])
            try:
                store.add_info_event(self.con, "cycle_hook_fail", None, f"週期鉤子失敗（{ev.get('kind')}）：{str(e)[:200]}")
            except Exception:
                pass

    # ---------- 每 tick ----------
    def _cycle_tick(self) -> None:
        try:
            self._wip_publish()
            if self._cycle_mode() == "off":
                self._cycle_urgent_wait = None
                return
            self._cycle_run()
        except Exception as e:                                   # 週期壞了不能拖垮背景循環
            log.error("CYCLE error=%r", e)
            self._note_error("週期", f"staging 週期失敗（不影響測試）：{type(e).__name__}: {str(e)[:200]}")

    def _cycle_run(self) -> None:
        st = self._cycle_get()
        s = st["state"]
        if s == "ACCUMULATE":
            self._cycle_try_cut(st)
        elif s == "CUT":
            self._cycle_launch(st, "cycle")
        elif s == "FULL_TEST":
            if not self._cycle_running():
                self._cycle_launch(st, "cycle")                  # 重啟、infra、被取消：同頭再排
        elif s == "STABILIZE":
            self._cycle_stabilize(st)
        elif s == "PROMOTE":
            self._cycle_promote(st)
        elif s == "BACK_MERGE":
            self._cycle_back_merge(st)

    def _cycle_running(self) -> bool:
        return any(j.kind in CYCLE_KINDS for j in self.jobs.values())

    def _cycle_round_on_staging(self) -> bool:
        """ROUND-TARGET：週期在 FULL_TEST／STABILIZE 時整輪改跑 staging（push 才讓出 main 的整輪；dry 不擋任何東西）。"""
        if self._cycle_mode() != "push":
            return False
        return self._cycle_get()["state"] in ("FULL_TEST", "STABILIZE")

    # ---------- 切版 ----------
    def _cycle_try_cut(self, st: dict) -> None:
        now = self.clock()
        every = getattr(self.cfg, "cycle_cut_every_s", 14400)
        cap = getattr(self.cfg, "cycle_wip_cap", 20)
        last = st.get("cut_at")
        n = self._wip_count()
        why = None
        if cap and n >= cap:
            # 張數到上限要切版前，用遠端的 stable 再數一次（剛推完 stable 時本機副本可能是舊的）：
            # 遠端數不到上限就不切（除非時間也到，那就照時間切）。
            n = self._wip_count(remote=True)
            if cap and n >= cap:
                why = f"wip n={n} cap={cap}"
            elif last is None or now - float(last) >= every:
                why = "first_cut" if last is None else f"every {int(every)}s"
            else:
                return
        elif last is None or now - float(last) >= every:
            why = "first_cut" if last is None else f"every {int(every)}s"
        if why is None:
            return
        main = self.main
        if not main:
            return
        br = self._cycle_staging_branch()
        cur = self.repo.branch_sha(br)
        if cur and cur != main and not self.repo.is_ancestor(cur, main):
            sig = f"{cur}>{main}"
            if st.get("refused") != sig:
                st["refused"] = sig
                self._cycle_save(st)
                log.warning("CYCLE refused=staging_nonff staging=%s main=%s", _s9(cur), _s9(main))
                self._cycle_event({"kind": "refused", "why": "staging_nonff", "sha": main, "staging_before": cur})
            return
        if self._cycle_mode() == "push":
            if cur is None:
                self.repo.create_branch(main, br)
            elif cur != main:
                self.repo.push_branch_ff(main, br, cur)
        else:
            log.info("CYCLE would_push staging=%s", _s9(main))
        st.update({"staging_sha": main, "cut_sha": main, "cut_at": now, "reds": [], "fix_tries": {}, "fix_cards": [],
                   "fixes_since_sync": 0, "last_sync": now, "full_runs": 0, "first_pass": None, "revert_sent": {},
                   "pending": "full", "refused": None, "bm_tried": None, "bm_conflict": None, "wip_at_cut": n})
        self._cycle_go(st, "CUT", why)
        self._cycle_launch(st, "cycle")

    def _cycle_staging_branch(self) -> str:
        return getattr(self.cfg, "staging_branch", "") or "staging"

    # ---------- 派工（urgent＋軟搶佔） ----------
    def _cycle_launch(self, st: dict, kind: str) -> bool:
        if self._cycle_running():
            return False
        sha = st.get("staging_sha")
        if not sha:
            return False
        only = None
        if kind == "cycle_subset":
            reds = sorted(st.get("reds") or [])
            if not reds:
                kind = "cycle"
            else:
                only = ",".join(reds)
        cores, to = self._loop_cfg()
        ok = self._launch(kind, "gate", sha, cores, to, base_sha=sha, head_sha=sha, only=only)
        if not ok:
            self._cycle_urgent_wait = kind                        # 等核：軟搶佔開始生效
            return False
        self._cycle_urgent_wait = None
        st["pending"] = "subset" if kind == "cycle_subset" else "full"   # 收到結果才清（重啟後沒在跑會重排；一審 2）
        if kind == "cycle_subset":
            log.info("CYCLE subset items=%d sha=%s", len(only.split(",")), _s9(sha))
            self._cycle_save(st)
        else:
            log.info("CYCLE round target=staging sha=%s", _s9(sha))
            if st["state"] != "FULL_TEST":
                self._cycle_go(st, "FULL_TEST", "full_test_started")
            else:
                self._cycle_save(st)
        return True

    def _cycle_soft_hold(self, kind: str, kind_prio: int) -> bool:
        """_launch 呼叫：週期工作在等核時，normal／background 的新工作先不派（跑到一半的不動）。"""
        if not getattr(self, "_cycle_urgent_wait", None) or kind in CYCLE_KINDS:
            return False
        if kind_prio < PRIOS["normal"]:
            return False
        self._cycle_hold_n = getattr(self, "_cycle_hold_n", 0) + 1
        return True

    def _cycle_hold_prio(self) -> Optional[int]:
        """tick 給租約池的 hold：週期在等核時，normal 以下的租約先不授予。"""
        return PRIOS["normal"] if getattr(self, "_cycle_urgent_wait", None) else None

    def _cycle_hold_report(self) -> None:
        """每 tick 印一次被擋的數（自己的工作＋等著的低優先租約），數字沒變不重印。"""
        if not getattr(self, "_cycle_urgent_wait", None):
            self._cycle_hold_n = 0
            self._cycle_hold_last = None
            return
        try:
            waiting = self.con.execute("SELECT COUNT(*) FROM leases WHERE status='waiting' AND prio>=?",
                                       (PRIOS["normal"],)).fetchone()[0]
        except Exception:
            waiting = 0
        n = int(getattr(self, "_cycle_hold_n", 0) or 0) + int(waiting or 0)
        if n and n != getattr(self, "_cycle_hold_last", None):
            log.info("LEASE hold_low reason=urgent_waiting n=%d", n)
        self._cycle_hold_last = n
        self._cycle_hold_n = 0

    # ---------- 結果 ----------
    def _on_cycle(self, j, res) -> None:
        try:
            self._on_cycle_inner(j, res)
        except Exception as e:
            log.error("CYCLE error=%r", e)
            self._note_error("週期", f"週期結果處理失敗：{type(e).__name__}: {str(e)[:200]}")

    def _cycle_perf(self, j, res, st) -> None:
        """單的 CPU 秒照種類記（cycle／cycle_subset），給 TOOL-CYCLE-METRICS 算 retry_cpu。"""
        try:
            wall = None
            r = self.con.execute("SELECT started_at, finished_at FROM runs WHERE id=?", (j.run_id,)).fetchone()
            if r is not None and r["finished_at"]:
                wall = round(float(r["finished_at"]) - float(r["started_at"] or 0), 1)
            retry = j.kind == "cycle_subset" or int(st.get("full_runs") or 0) > 0
            cpu = getattr(res, "cpu_s", None)
            self._cycle_log({"rec": "run", "kind": j.kind, "at": self.clock(), "sha": j.head_sha, "status": res.status,
                             "cpu_s": cpu, "wall_s": wall, "cores": len(j.cores) or j.units, "retry": bool(retry),
                             "cut_at": st.get("cut_at")})
            store.emit(self.con, "loop_perf", None, {"main_sha": j.head_sha, "perf": {
                "kind": j.kind, "target": "staging", "result": res.status, "wall_s": wall,
                "cpu_s": getattr(res, "cpu_s", None), "cores": len(j.cores) or j.units, "retry": bool(retry),
                "items": len(res.failed_items or [])}, "detail": f"staging 週期 {j.kind}"}, force=True)
        except Exception as e:
            log.warning("CYCLE perf_fail why=%r", e)

    def _on_cycle_inner(self, j, res) -> None:
        st = self._cycle_get()
        if res.status not in ("cancelled", "infra"):
            self._cycle_perf(j, res, st)
        if res.status in ("infra", "cancelled"):
            st["pending"] = "subset" if j.kind == "cycle_subset" else "full"
            self._cycle_save(st)                                  # 沒跑成：下一 tick 同頭重排
            return
        if j.head_sha != st.get("staging_sha") or st["state"] not in ("FULL_TEST", "STABILIZE"):
            return                                                # staging 已換頭（或週期已往前）：舊結果丟掉
        st["pending"] = None
        failed = set(res.failed_items or ())
        if res.status == "timeout" and not failed:
            failed = set(j.only.split(",")) if getattr(j, "only", None) else {"timeout"}
        if j.kind == "cycle_subset":
            if res.status == "pass" and not failed:
                st["pending"] = "full"
                self._cycle_go(st, "FULL_TEST", "subset_green")
                self._cycle_launch(st, "cycle")
                return
            st["reds"] = sorted(failed & set(st.get("reds") or []) or failed)
            self._cycle_check_revert(st)
            self._cycle_save(st)
            return
        summ = {}
        try:
            from . import executor
            rp = self.con.execute("SELECT report_path FROM runs WHERE id=?", (j.run_id,)).fetchone()
            summ = executor.read_report_summaries(rp[0]) if rp and rp[0] else {}
        except Exception:
            summ = {}
        summary = self._stable_summary(j.head_sha, res, summ, getattr(j, "run_id", None))
        summary.update({"target": "staging", "mode": "cycle", "round": f"cycle#{getattr(j, 'run_id', '')}"})
        self._cycle_write_summary(j.head_sha, summary)
        stable_cur = self.repo.branch_sha(getattr(self.cfg, "stable_branch", "stable")) or ""
        g = self._stable_gate(j.head_sha, stable_cur, summary, extra=("--cycle",))
        first = int(st.get("full_runs") or 0) == 0
        st["full_runs"] = int(st.get("full_runs") or 0) + 1
        if g.get("ok") is True:
            if st.get("first_pass") is None:
                st["first_pass"] = first
            st["reds"] = []
            self._cycle_go(st, "PROMOTE", "gate_ok")
            self._cycle_promote(st)
            return
        if st.get("first_pass") is None:
            st["first_pass"] = False
        c2 = g.get("c2") if isinstance(g.get("c2"), dict) else {}
        reds = g.get("outside") or c2.get("outside") or sorted(failed) or ["gate"]
        st["reds"] = sorted(str(x) for x in reds)
        self._cycle_check_revert(st)
        if st["state"] != "STABILIZE":
            self._cycle_go(st, "STABILIZE", f"red n={len(st['reds'])}" + (f" error={g.get('error')}"[:120] if g.get("error") else ""))
        else:
            self._cycle_save(st)

    def _cycle_write_summary(self, sha: str, summary: dict) -> None:
        """這一輪的摘要帶 target=staging，跟 main 的 rounds/<sha>.json 分開放（state_dir/rounds/staging-<sha>.json）。"""
        try:
            d = os.path.join(self.cfg.state_dir, "rounds")
            os.makedirs(d, exist_ok=True)
            safe = "".join(ch if ch.isalnum() else "_" for ch in str(sha))[:80]
            p = os.path.join(d, f"staging-{safe}.json")
            with open(p + ".tmp", "w", encoding="utf-8") as f:
                json.dump(summary, f, ensure_ascii=False, indent=1)
            os.replace(p + ".tmp", p)
        except OSError as e:
            log.warning("寫 staging 摘要失敗：%r", e)

    def _cycle_check_revert(self, st: dict) -> None:
        sent = st.setdefault("revert_sent", {})
        tries = st.get("fix_tries") or {}
        for item in st.get("reds") or []:
            n = int(tries.get(item, 0) or 0)
            if n >= REVERT_AFTER_TRIES and sent.get(item) != n:
                sent[item] = n
                log.info("CYCLE revert_due item=%s", item)
                self._cycle_event({"kind": "revert_due", "item": item, "tries": n, "sha": st.get("staging_sha"),
                                   "fix_cards": list(st.get("fix_cards") or [])[-CYCLE_LIST_MAX:],
                                   "suspects": self._cycle_suspects(st)})

    def _cycle_suspects(self, st: dict) -> List[str]:
        """肇事提交候選：stable 到切版點之間進來的提交（舊→新）。"""
        try:
            stable = self.repo.branch_sha(getattr(self.cfg, "stable_branch", "stable"))
            cut = st.get("cut_sha") or st.get("staging_sha")
            fn = getattr(self.repo, "commits_between", None)
            if not stable or not cut or fn is None:
                return []
            return [str(x) for x in fn(stable, cut)][-CYCLE_LIST_MAX:]
        except Exception:
            return []

    # ---------- 穩定化 ----------
    def _cycle_note_staging_merge(self, names: List[str], new_tip: str) -> None:
        """修卡合進 staging（_after_staging_merge 呼叫）：記卡名，下一 tick 看到頭變了就開子集。"""
        st = self._cycle_get()
        if st["state"] != "STABILIZE":
            return
        st["fix_cards"] = (list(st.get("fix_cards") or []) + list(names))[-CYCLE_LIST_MAX:]
        nxt = set(st.get("tries_next") or [])
        for n in names:
            items = self._card_red_items(n)
            if items:
                nxt |= set(items)                                  # 只替這張修卡 red_items 列的項目加一（裁定 1 第 4 條）
            else:
                cur = sorted(st.get("reds") or [])
                log.info("CYCLE fix_try_fallback card=%s items=%s", n, ",".join(cur) or "-")
                nxt |= set(cur)                                    # 卡上沒有 red_items（人工開的修卡）：退回當下所有紅項都加一
        st["tries_next"] = sorted(nxt)
        self._cycle_save(st)

    def _card_red_items(self, branch: str) -> Optional[List[str]]:
        """看板上這條分支那張卡登記的 red_items 項目名（GET /api/cards 找 branch 相同的卡）；讀不到或沒登記回 None。
        權杖檔順序：cycle.board_token_file → wt_gc.board_token_file → source.token_file（/api/cards 要讀取權限，
        不能再借 queue 權限的 source.token_file 打頭陣）；都沒有就無權杖打，失敗照舊只印警告回 None。"""
        fetch = getattr(self, "card_red_fetch", None)              # 測試用
        if fetch is not None:
            return fetch(branch)
        src = getattr(self.cfg, "source", None) or {}
        url = str(src.get("url") or "")
        if not url:
            return None
        try:
            import urllib.parse
            import urllib.request
            from .source import read_token
            u = urllib.parse.urlsplit(url)
            headers = {"Accept": "application/json", "User-Agent": "relativistic-jet"}
            token_file = str(getattr(self.cfg, "cycle_board_token_file", "") or "")
            if not token_file:
                token_file = str(getattr(self.cfg, "wt_gc_board_token_file", "") or "")
            if not token_file:
                token_file = str(src.get("token_file") or "")
            if token_file:
                headers["Authorization"] = "Bearer " + read_token(token_file)
            req = urllib.request.Request(f"{u.scheme}://{u.netloc}/api/cards", headers=headers)
            with urllib.request.urlopen(req, timeout=float(src.get("timeout_s") or 30)) as r:
                data = json.loads(r.read(8 << 20).decode("utf-8"))
            rows = data if isinstance(data, list) else (data.get("cards") or data.get("items") or [])
            for c in rows:
                if isinstance(c, dict) and c.get("branch") == branch:
                    items = [str(x.get("item")) for x in (c.get("red_items") or []) if isinstance(x, dict) and x.get("item")]
                    return items or None
        except Exception as e:
            log.warning("CYCLE red_items_fetch_fail branch=%s why=%r", branch, e)
        return None

    def _cycle_stabilize(self, st: dict) -> None:
        now = self.clock()
        mode = self._cycle_mode()
        if mode == "push":
            # 先看本機副本（remote_branch_sha，背景 fetch 會更新成遠端頭）：跟 staging_sha 一樣就不上網；
            # 不一樣才上網問一次，以遠端為準——遠端說沒變就當沒事，不取消工作、不加修的次數。
            fn = getattr(self.repo, "remote_branch_sha", None)
            local = fn(self._cycle_staging_branch()) if fn is not None else None
            cur = local if local is not None and local == st.get("staging_sha") \
                else self.repo.branch_sha(self._cycle_staging_branch())
        else:
            cur = st.get("staging_sha")
        if cur and cur != st.get("staging_sha"):
            st["staging_sha"] = cur
            tries = st.setdefault("fix_tries", {})
            if st.get("tries_next") is None:                       # 頭變了卻沒記到是哪張修卡（例如人手推 staging）：退回全加
                log.info("CYCLE fix_try_fallback card=- items=%s", ",".join(sorted(st.get("reds") or [])) or "-")
                bump = set(st.get("reds") or [])
            else:
                bump = set(st.get("tries_next") or []) & set(st.get("reds") or [])
            for item in sorted(bump):
                tries[item] = int(tries.get(item, 0) or 0) + 1
            st["tries_next"] = None
            st["fixes_since_sync"] = int(st.get("fixes_since_sync") or 0) + 1
            st["pending"] = "subset"
            self._cycle_save(st)
            for rid, j in list(self.jobs.items()):                # 舊頭的子集／全量已經沒意義：取消（只動週期自己的工作）
                if j.kind in CYCLE_KINDS and j.head_sha != cur:
                    try:
                        self.executor.cancel(j.handle)
                    except Exception as e:
                        log.warning("CYCLE cancel_fail run=%s why=%r", rid, e)
                    self._release_job(rid, "cancelled")
        if st.get("pending") and not self._cycle_running():
            self._cycle_launch(st, "cycle_subset" if st["pending"] == "subset" else "cycle")
        mid = getattr(self.cfg, "cycle_midsync_s", 14400)
        if mid and int(st.get("fixes_since_sync") or 0) > 0 and now - float(st.get("last_sync") or now) >= mid:
            ok = self._cycle_merge_back(st, midsync=True)
            if ok:
                st["fixes_since_sync"] = 0
                st["last_sync"] = now
                self._cycle_save(st)
        if mode == "dry" and now - float(st.get("cut_at") or now) >= getattr(self.cfg, "cycle_cut_every_s", 14400):
            # dry 修卡進不了 staging，穩定化不會自己結束：到下一個切版時間就重新開一輪（照算照印，好對帳）
            self._cycle_go(st, "ACCUMULATE", "dry_restart")

    # ---------- 推進 ----------
    def _cycle_promote(self, st: dict) -> None:
        sha = st.get("staging_sha")
        br = getattr(self.cfg, "stable_branch", "stable")
        cur = self.repo.branch_sha(br)
        if cur is None:
            self._cycle_refuse(st, "nostable", sha)
            return
        if cur != sha and not self.repo.is_ancestor(cur, sha):
            self._cycle_refuse(st, "stable_nonff", sha, cur)
            return
        if self._cycle_mode() == "push":
            if cur != sha:
                self.repo.push_branch_ff(sha, br, cur)
            log.info("CYCLE pushed stable=%s from=%s", _s9(sha), _s9(cur))
            store.audit(self.con, "jet", "cycle-promote", {"from": cur, "to": sha})
            self._cycle_event({"kind": "promote", "sha": sha, "stable_before": cur,
                               "first_pass": st.get("first_pass"), "full_runs": st.get("full_runs")})
        else:
            log.info("CYCLE would_push stable=%s from=%s", _s9(sha), _s9(cur))
            st["virtual_stable"] = sha
        st["promoted_at"] = self.clock()
        st["refused"] = None
        st["bm_tried"] = None                                     # 中途回流試過的不算：進回流重試一次、撞了照發事件（一審 4）
        self._cycle_go(st, "BACK_MERGE", "promoted" if self._cycle_mode() == "push" else "promoted_dry")
        self._cycle_back_merge(st)

    def _cycle_refuse(self, st: dict, why: str, sha, cur=None) -> None:
        sig = f"{why}:{sha}:{cur}"
        if st.get("refused") == sig:
            return
        st["refused"] = sig
        self._cycle_save(st)
        log.warning("CYCLE refused=%s target=%s stable=%s", why, _s9(sha), _s9(cur))
        self._cycle_event({"kind": "refused", "why": why, "sha": sha, "stable_before": cur})

    # ---------- 回流 ----------
    def _cycle_back_merge(self, st: dict) -> None:
        if self._cycle_merge_back(st, midsync=False):
            st["bm_conflict"] = None
            st["bm_tried"] = None
            self._cycle_go(st, "ACCUMULATE", "backmerged")

    def _cycle_merge_back(self, st: dict, midsync: bool) -> bool:
        """把 staging 合回 main（--no-ff）。回 True＝已在 main 裡或合好了；False＝撞檔或 main 剛動（下一 tick 再試）。"""
        stg = st.get("staging_sha")
        main = self.main
        if not stg or not main or self.repo.is_ancestor(stg, main):
            return True
        if st.get("bm_tried") == main:
            return False                                          # 這個 main 已經試過撞檔：等 main 動（解衝突卡合入）再試
        new, files = self.repo.back_merge(stg, main)
        if files or not new:
            st["bm_tried"] = main
            st["bm_conflict"] = list(files or [])[:CYCLE_LIST_MAX]
            self._cycle_save(st)
            log.warning("CYCLE backmerge_conflict files=%s", ",".join(files or []) or "-")
            self._cycle_event({"kind": "backmerge_conflict", "sha": stg, "main": main, "files": list(files or [])[:CYCLE_LIST_MAX],
                               "midsync": midsync})
            return False
        if self._cycle_mode() == "push":
            try:
                self.repo.fast_forward_main(new, main)
            except MainMoved:
                return False
            self.main = new
            log.info("CYCLE backmerge pushed main=%s staging=%s midsync=%d", _s9(new), _s9(stg), int(midsync))
        else:
            log.info("CYCLE would_push main=%s staging=%s midsync=%d", _s9(new), _s9(stg), int(midsync))
        return True

    def _cycle_backmerge_hold(self, name: str) -> bool:
        """回流撞檔停在 BACK_MERGE 時，main 只收 dev/backmerge-*（push 才擋；dry 不擋任何合入）。"""
        if self._cycle_mode() != "push":
            return False
        st = self._cycle_get()
        if st["state"] != "BACK_MERGE" or not st.get("bm_conflict"):
            return False
        if fnmatch.fnmatchcase(name, BACKMERGE_PATTERN) or self._is_staging_card(name):
            return False
        return True

    # ---------- WIP 上限 ----------
    def _stable_sha(self, branch: str, remote: bool = False):
        """stable 的頭：remote=True 上網問（branch_sha）；平常看本機副本（remote_branch_sha），
        repo 沒這支就退回上網問（舊行為）。"""
        if remote:
            return self.repo.branch_sha(branch)
        fn = getattr(self.repo, "remote_branch_sha", None)
        return fn(branch) if fn is not None else self.repo.branch_sha(branch)

    def _wip_count(self, remote: bool = False) -> int:
        """main 領先 stable 幾張卡：stable..main 第一親代上排隊器的合入提交數（切版與 WIP 上限共用這一支）。
        dry 不推 stable：改從上一輪「照算該推到的 stable」（virtual_stable）數起，免得 dry 一直以為超量、連續切版。
        平常看本機副本的 stable（remote_branch_sha，背景 fetch 更新，不上網）；remote=True 才上網問遠端
        （剛推完 stable 那一下副本可能是舊的，_cycle_try_cut 要切版前用這一支重數確認）。"""
        br = getattr(self.cfg, "stable_branch", "stable")
        if self._cycle_mode() == "dry":
            stable = self._cycle_get().get("virtual_stable")
            if stable is None:
                stable = self._stable_sha(br, remote)
        else:
            stable = self._stable_sha(br, remote)
        main = self.main
        if not stable or not main or stable == main:
            return 0
        key = (stable, main)
        cache = getattr(self, "_wip_cache", None)
        if cache and cache[0] == key:
            return cache[1]
        fn = getattr(self.repo, "queue_merge_count", None)
        n = int(fn(stable, main)) if fn is not None else 0
        self._wip_cache = (key, n)
        return n

    def _wip_publish(self) -> None:
        mode = getattr(self.cfg, "wip_cap_mode", "off") or "off"
        if mode == "off" and self._cycle_mode() == "off":
            return
        try:
            n = self._wip_count()
        except Exception:
            n = None
        self._put("wip", {"n": n, "cap": getattr(self.cfg, "cycle_wip_cap", 20), "mode": mode})

    def _wip_hold(self, name: str) -> bool:
        mode = getattr(self.cfg, "wip_cap_mode", "off") or "off"
        if mode == "off":
            return False
        if any(fnmatch.fnmatchcase(name, p) for p in WIP_EXEMPT):
            return False
        cap = getattr(self.cfg, "cycle_wip_cap", 20)
        n = self._wip_count()
        if not cap or n < cap:
            return False
        seen = getattr(self, "_wip_logged", None)
        if seen is None:
            seen = self._wip_logged = {}
        if seen.get(name) != (n, mode):
            seen[name] = (n, mode)
            log.info("WIP_CAP %s card=%s n=%d cap=%d", "hold" if mode == "on" else "would_hold", name, n, cap)
        return mode == "on"
