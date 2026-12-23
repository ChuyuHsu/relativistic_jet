"""自測派工與收結果、紅項複驗。純搬移自 scheduler.py。"""
import json
import logging
import os
import shutil
import subprocess
import threading
import time
from typing import Callable, Dict, List, Optional, Set, Tuple

from . import executor, store
from .batch import GREEN, RED, PENDING, ladder, judge
from .executor import Job
from .gitops import MainMoved
from .states import Event
from .sched_common import (S, log, MAX_OVERLOAD_RETRY, UNKNOWN_GRACE_S, Running, ActiveBatch)


class SelftestMixin:
    # ---------- 自測 ----------
    def _chain(self, name) -> List:
        rows, r = [], store.get_branch(self.con, name)
        while r is not None and (not rows or r["state"] != S.MERGED.value):
            rows.append(r)
            r = store.get_branch(self.con, r["parent"]) if r["parent"] else None
        return rows[::-1]

    def _timing_only(self, items) -> bool:
        """這批新紅項全是計時類（項目名符合 policy.timing_items）：負載下偶發紅，先在同一個提交上單獨重跑。"""
        import re
        if not self.cfg.flaky_retry or not items or not self.cfg.timing_items:
            return False
        return all(any(re.search(p, i) for p in self.cfg.timing_items) for i in items)

    RECHECK_INFRA_MAX = 2        # 同一張卡在 main 上重跑連續幾次 infra 就不再重排、直接認定自測紅

    def _run_base_sha(self, j):
        """這次工作開跑時的底（runs.base_sha）；查不到回 None。正規卡＝main 頭，staging 卡＝staging 頭。"""
        rid = getattr(j, "run_id", None)
        if rid:
            try:
                r = self.con.execute("SELECT base_sha FROM runs WHERE id=?", (rid,)).fetchone()
                if r is not None and r["base_sha"]:
                    return r["base_sha"]
            except Exception:
                pass
        return getattr(j, "base_sha", None)

    def _board_prio(self, name) -> float:
        """看板清單上這張卡的優先序（數字小的先）。跟手動的 jet priority 共存：手動值（大的先）優先比，同值才看這個；
        沒有來源、清單沒帶就排最後（同為沒帶的照原順序）。"""
        e = (self._entries or {}).get(name)
        p = e.get("priority") if e else None
        return float(p) if isinstance(p, (int, float)) and not isinstance(p, bool) else float("inf")

    DOUBLE_AFTER_TIMEOUTS = 2    # 同一張卡同一個提交連續自測逾時幾次，下一次就用兩倍核（不分片，仍受 600 秒限制）
    DOUBLE_MAX = 2               # 同時最多幾張雙倍卡
    DOUBLE_KEEP_SLOTS = 2        # 雙倍卡不准把一般卡的槽搶到剩不到這麼多

    def _timeouts_of(self, name, sha) -> int:
        raw = store.get_meta(self.con, "st_to:" + name)
        try:
            d = json.loads(raw) if raw else {}
        except ValueError:
            d = {}
        return int(d.get("n", 0)) if d.get("sha") == sha else 0

    LOW_PARALLEL_CORES = 3.0     # 逾時時平均用核低於這個數：測項並行度低，加核沒用，不加倍

    def _low_parallel(self, name, sha) -> bool:
        raw = store.get_meta(self.con, "st_to:" + name)
        try:
            d = json.loads(raw) if raw else {}
        except ValueError:
            d = {}
        return bool(d.get("low")) and d.get("sha") == sha

    def _note_selftest_result(self, name, sha, timed_out, avg_cores=None):
        """記連續逾時次數（同一個提交）；出現逾時以外的結果、或提交換了，就歸零。
        avg_cores＝這次逾時平均用了幾個核（工作群組 CPU 秒數 ÷ 牆鐘）；低於 LOW_PARALLEL_CORES 就標記「加核無效」。"""
        n = self._timeouts_of(name, sha) + 1 if timed_out else 0
        low = bool(timed_out and avg_cores is not None and avg_cores < self.LOW_PARALLEL_CORES)
        store.set_meta(self.con, "st_to:" + name, json.dumps({"sha": sha, "n": n, "low": low}) if n else "")
        return n, low

    @staticmethod
    def _avg_cores(res, j):
        cpu = getattr(res, "cpu_s", None)
        wall = getattr(res, "duration_s", 0) or getattr(j, "timeout_s", 0) or 0
        return (cpu / wall) if cpu is not None and wall > 0 else None

    def _is_double(self, j) -> bool:
        return j.kind == "selftest" and j.units > self.cfg.selftest_cores

    AGING_STEP_S = 3600     # 每等這麼久，有效優先序升一級（數字減 1），免得老卡被新來的小數字卡一直插隊

    def _selftest_order_key(self, r, now):
        """自測派工順序：手動 prio_override（大的先）→ HOTFIX 最先 → 底是 staging 的卡 → 看板優先序（每等 60 分鐘升一級）→ 先到先排。
        父卡規則不在這裡（子卡要等父卡綠，由 _parent_waiting／_ancestor_unproven 擋，順序不影響）。"""
        base = self._board_prio(r["name"])
        if base == float("inf"):
            base = 1000.0                                  # 清單沒帶優先序：排最後，但一樣會隨等待時間往前
        waited = max(0, int((now - (r["seen_at"] or now)) // self.AGING_STEP_S))
        eff = base - waited
        bname = r["name"].lower()
        bname = bname[4:] if bname.startswith("dev/") else bname
        hot = 0 if bname.startswith("hotfix-") else 1   # 只認 HOTFIX- 前綴；dev/fix-loop-*（背景輪次自動修卡）走一般優先序，不插隊
        stg = 0 if self._is_staging_card(r["name"]) else 1   # 穩定化在等的修卡：排在一般卡前面
        return (-r["prio_override"], hot, stg, eff, r["seen_at"], r["name"])

    def _selftest_reserve_units(self) -> int:
        """有已放行卡在等自測時，要留給它們的核數（池單位，跟 selftest_cores 同單位）。

        租約配核在每輪 tick 的自測派工之前跑：普通租約（看板單、小單）拿到已釋出的核就整批占滿，
        自測永遠等不到（連續來單時餓死）。所以配普通租約前先留出這幾顆：以「還能再開的自測槽」
        算（每張要一個 selftest_cores），且不超過設定 reserve_for_selftest（有設時）。
        沒放行（先審後測）、被擋、等父卡、槽已滿、或每日完整層在等核時，自測本來就不會派，回 0 不留。
        """
        if self._nightly_starving():
            return 0
        rows = []
        for r in store.list_branches(self.con, S.PENDING.value):
            if self._direct_docs(r):
                continue
            if self.cfg.order == "review_first" and not self._approved(r):
                continue
            if r["name"] in self._blocked or self._parent_waiting(r):
                continue
            if any(x["state"] in (S.REJECTED.value, S.HALTED.value) for x in self._chain(r["name"])[:-1]):
                continue
            rows.append(r)
        if not rows:
            return 0
        slots = sum(2 if self._is_double(j) else 1 for j in self.jobs.values() if j.kind == "selftest")
        lim = self.cfg.max_selftest_slots
        if lim:
            if slots >= lim:
                return 0
            want = min(len(rows), lim - slots)
        else:
            want = len(rows)
        units = want * self.cfg.selftest_cores
        if self.cfg.reserve_for_selftest:
            units = min(units, self.cfg.reserve_for_selftest)
        return units

    def _dispatch_selftests(self):
        c = self.con
        if self._nightly_starving():
            return                                            # 每日完整層等核太久：先不派新自測，讓核空出來給它
        if self._stacker.pending("selftest"):
            return                                            # 疊單還在背景算
        rows = [r for r in store.list_branches(c, S.PENDING.value) if not self._direct_docs(r)]
        now = self.clock()
        rows.sort(key=lambda r: self._selftest_order_key(r, now))
        in_use = sum(j.units for j in self.jobs.values() if j.kind == "selftest")
        slots = sum(2 if self._is_double(j) else 1 for j in self.jobs.values() if j.kind == "selftest")
        doubles = sum(1 for j in self.jobs.values() if self._is_double(j))
        wanted = self.batch is not None or bool(store.list_branches(c, S.QUEUED.value))
        for r in rows:
            if self.cfg.order == "review_first" and not self._approved(r):
                continue                                      # 先審後測：沒放行的版本不花測試資源
            if r["name"] in self._blocked or self._parent_waiting(r):
                continue
            k = 2 if (self._timeouts_of(r["name"], r["head_sha"]) >= self.DOUBLE_AFTER_TIMEOUTS
                      and not self._low_parallel(r["name"], r["head_sha"])) else 1   # 連續逾時：這次用兩倍核、佔兩個槽（並行度低的不加倍）
            lim = self.cfg.max_selftest_slots
            if lim and slots >= lim:
                break                                         # 同時自測槽數上限（硬上限，不論有沒有批測）
            if k == 2 and (doubles >= self.DOUBLE_MAX or (lim and lim - (slots + 2) < self.DOUBLE_KEEP_SLOTS)
                           or (lim and slots + 2 > lim)):
                continue                                      # 雙倍卡太多、或會把一般卡的槽搶到剩不到 2 槽：這張先排隊，讓別的先
            if wanted and in_use + self.cfg.selftest_cores * k > self.cfg.reserve_for_selftest:
                if k == 2: continue
                break
            lim2 = self.cfg.max_selftest_slots_with_batch
            if wanted and lim2 and slots + k > lim2:
                if k == 2: continue
                break                                         # 有批測在等：自測槽數的硬上限
            if r["parent"]:
                if any(x["state"] in (S.REJECTED.value, S.HALTED.value) for x in self._chain(r["name"])[:-1]):
                    continue                                  # 祖先被退回：等它好了再測
                if r["name"] in self._wait_proven:
                    if self._ancestor_unproven(r["name"]):
                        continue
                    self._wait_proven.discard(r["name"])
            if self._stale_parent(r):
                self._reject_stale(r)
                continue
            chain = self._chain(r["name"])
            # 底是合入目標的頭（main 或 staging），不是父卡的頭：父卡已經在 chain 裡，拿它當底會把它自己壓成空的
            items = [(x["name"], x["head_sha"]) for x in chain]
            res, base_sha = self._stack_selftest(self._target_head_sha(r["name"]) or self.main, items)   # base_sha＝算的時候的底
            if res is None:
                break                                         # 交給背景算了：好了再派，後面的卡不插隊
            kept = set(res.kept)
            empty = set(getattr(res, "empty", None) or ())
            failed = getattr(res, "failed", None) or {}
            skipped = [i for i in range(len(chain)) if i not in kept]
            for i in skipped:
                why_code = "empty" if i in empty else "regen" if i in failed else "conflict"
                log.info("JET_STACK_SKIP card=%s who=%s idx=%d why=%s", r["name"], chain[i]["name"], i, why_code)
            child_idx = len(chain) - 1
            # 只有父卡是空的（內容已在底版）、子卡自己疊得上：照疊好的結果測子卡，不退。
            if skipped and not (child_idx in kept and all(i in empty for i in skipped)):
                anc_conflict = next((i for i in skipped if i < child_idx and i not in empty and i not in failed), None)
                anc_failed = next((i for i in skipped if i < child_idx and i in failed), None)
                if anc_conflict is not None:
                    why = f"父卡 {chain[anc_conflict]['name']} 疊不上 main（撞檔），子卡退回"
                elif child_idx in failed:
                    why = failed[child_idx]
                elif child_idx in empty:
                    why = "壓合結果是空的（內容已在 main？不測也不合）"
                elif anc_failed is not None:
                    why = f"父卡 {chain[anc_failed]['name']} {failed[anc_failed]}，子卡退回"
                else:
                    why = "疊不上 main（撞檔）" if len(chain) == 1 else "疊不上 main 加父卡（撞檔）"
                self._stack_spent(items)
                store.apply_event(c, r["name"], Event.CONFLICT_MAIN, reject_reason=why)
                store.add_event(c, "conflict", r["name"], "自測前" + why)
                continue
            if not self._launch("selftest", "selftest", res.prefixes[-1], self.cfg.selftest_cores * k,
                                self.cfg.selftest_timeout_s, branch=r["name"],
                                base_sha=base_sha, head_sha=r["head_sha"]):
                break
            self._stack_spent(items)
            store.apply_event(c, r["name"], Event.SELFTEST_START)
            jr = next((j for j in self.jobs.values() if j.branch == r["name"] and j.kind == "selftest"), None)
            if jr is not None:
                store.emit(c, "selftest_started", r["name"], {"run_id": jr.run_id, "cores": ",".join(map(str, jr.cores))},
                           commit_sha=r["head_sha"])
            if k == 2:
                store.add_info_event(c, "selftest_double", r["name"],
                                     f"連續逾時 {self._timeouts_of(r['name'], r['head_sha'])} 次，這次用兩倍核（{self.cfg.selftest_cores * 2} 物理核）、佔兩個槽")
                doubles += 1
            in_use += self.cfg.selftest_cores * k
            slots += k

    def _on_selftest(self, j, res):
        with store.event_ctx(j.branch, j.approved_sha, j.retest):
            self._on_selftest_inner(j, res)

    def _on_selftest_inner(self, j, res):
        c = self.con
        row = store.get_branch(c, j.branch)
        if row is None or row["state"] != S.SELFTESTING.value:
            return
        if res.status in ("infra", "cancelled"):
            self._infra_retry("selftest:" + j.branch)
            store.apply_event(c, j.branch, Event.RETRY)
            return
        if res.status == "timeout" and getattr(res, "overloaded", False) \
                and self._overload.get(j.branch, 0) < MAX_OVERLOAD_RETRY:
            # 機器超載造成的逾時不是分支的錯：重排，不退回（連續幾次還逾時才算它的）
            self._overload[j.branch] = self._overload.get(j.branch, 0) + 1
            avg = self._avg_cores(res, j)
            self._note_selftest_result(j.branch, row["head_sha"], True, avg)        # 超載逾時也算連續逾時（雙倍核判斷用）
            store.add_info_event(c, "overload", j.branch, f"自測逾時但系統超載（工作只拿到 {res.cpu_s or 0:.0f} 秒 CPU，平均用 {avg or 0:.1f} 核），重排")
            store.apply_event(c, j.branch, Event.RETRY)
            return
        if self.source is not None and (j.approved_sha, j.retest) != (row["approved_sha"], row["retest"]):
            self._overload.pop(j.branch, None)               # 這是照舊放行（或舊重測計數）測的結果：丟掉，照現在的放行重測
            store.apply_event(c, j.branch, Event.RETRY)
            return
        self._overload.pop(j.branch, None)
        avg = self._avg_cores(res, j) if res.status == "timeout" else None
        n_to, low = self._note_selftest_result(j.branch, row["head_sha"], res.status == "timeout", avg)
        if low:
            store.add_info_event(c, "selftest_slow", j.branch,
                                 f"自測逾時，平均只用 {avg:.1f} 核（配給 {j.units} 個物理核）：加核沒用，是測項本身太慢，不加倍")
        base = self._known_red("selftest", self._run_base_sha(j) or self.main)   # staging 卡的底是 staging 頭（開跑時記在 runs.base_sha）
        self._store_items(j.run_id, res, base)
        if self._red(res, base) and self._ancestor_unproven(j.branch):
            self._wait_proven.add(j.branch)
            store.apply_event(c, j.branch, Event.RETRY)       # 父卡的錯不算子卡的：父卡過了再測一次
            return
        if self._red(res, base):
            new_red = set(res.failed_items) - base
            if res.status == "fail" and new_red and self._timing_only(new_red) \
                    and (j.branch, row["head_sha"]) not in self._retried and j.branch not in self._rc:
                self._retried.add((j.branch, row["head_sha"]))
                self._rc_wait[j.branch] = {"new_red": new_red, "items": list(res.failed_items), "run_id": j.run_id,
                                           "approved": (j.approved_sha, j.retest), "mode": "retry"}
                return                                         # 計時類新紅：先在同一個提交上只重跑那幾項（單獨一個工作），第二次綠就當抖動
            if self.cfg.recheck_red and res.status == "fail" and new_red and j.branch not in self._rc:
                self._rc_wait[j.branch] = {"new_red": new_red, "items": list(res.failed_items), "run_id": j.run_id,
                                           "approved": (j.approved_sha, j.retest)}
                return                                         # 先不判：新紅項放到乾淨 main 上單獨重跑，main 也紅就不是這張卡的錯
            why = "自測逾時" if res.status == "timeout" else \
                "自測紅：" + ",".join(sorted(set(res.failed_items) - base)) 
            store.apply_event(c, j.branch, Event.SELFTEST_FAIL, reject_reason=why)
            store.add_event(c, "rejected", j.branch, why)
        else:
            mr = self._main_red()
            if mr and not (set(res.failed_items) & set(mr["items"])):     # main 自己紅著，這張卡的自測沒有這些紅項：它能修
                self._mark_fixer(j.branch, row["head_sha"])
            store.apply_event(c, j.branch, Event.SELFTEST_PASS)

    # ---------- 紅項複驗、main 自己紅、純文件保險 ----------
    def _start_rechecks(self):
        for name, rec in list(self._rc_wait.items()):
            row = store.get_branch(self.con, name)
            if row is None or row["state"] != S.SELFTESTING.value:
                self._rc_wait.pop(name, None)
                continue
            tbase = self._target_head_sha(name) or self.main   # 複驗的乾淨底跟自測同一條：合入目標的頭
            sha = tbase
            if rec.get("mode") == "retry":
                chain = self._chain(name)
                if self._stacker.pending("recheck"):
                    continue
                st = self._stack("recheck", tbase, [(x["name"], x["head_sha"]) for x in chain])
                if st is None:
                    continue                               # 疊單還在背景算
                if len(st.kept) != len(chain):
                    self._rc_wait.pop(name, None)
                    store.apply_event(self.con, name, Event.RETRY)   # 疊不上了：回待自測，照一般流程處理
                    continue
                sha = st.prefixes[-1]
            if self._launch("recheck", "selftest", sha, self.cfg.selftest_cores, self.cfg.selftest_timeout_s,
                            branch=name, base_sha=tbase, only=",".join(sorted(rec["new_red"]))):
                self._rc[name] = self._rc_wait.pop(name)

    def _on_recheck(self, j, res):
        c = self.con
        rec = self._rc.pop(j.branch, None)
        row = store.get_branch(c, j.branch)
        if rec is None or row is None or row["state"] != S.SELFTESTING.value:
            return
        ctx = rec["approved"]
        with store.event_ctx(j.branch, ctx[0], ctx[1]):
            if res.status in ("infra", "cancelled"):
                cnt = getattr(self, "_rc_infra", None)
                if cnt is None:
                    cnt = self._rc_infra = {}
                n = cnt.get(j.branch, 0) + (1 if res.status == "infra" else 0)
                cnt[j.branch] = n
                if n >= self.RECHECK_INFRA_MAX and rec.get("new_red"):
                    # 在 main 上重跑連續出基礎設施錯誤（例如這張卡新增的店／測項 main 還不認得、整個跑不起來）：
                    # 再重排只會一直重測一直 infra，不如認定紅是這張卡自己的（main 上確認不了＝不能拿 main 紅當理由放過）
                    cnt.pop(j.branch, None)
                    why = "自測紅：" + ",".join(sorted(rec["new_red"])) + "（在 main 上重跑確認連續失敗，測項在 main 跑不起來，視為這張卡自己的紅）"
                    store.apply_event(c, j.branch, Event.SELFTEST_FAIL, reject_reason=why)
                    store.add_event(c, "rejected", j.branch, why)
                    return
                self._infra_retry("recheck:" + j.branch)
                store.apply_event(c, j.branch, Event.RETRY)
                return
            getattr(self, "_rc_infra", {}).pop(j.branch, None)
            if self.source is not None and tuple(ctx) != (row["approved_sha"], row["retest"]):
                store.apply_event(c, j.branch, Event.RETRY)        # 照舊放行測的結果：丟掉，照現在的放行重測
                return
            if rec.get("mode") == "retry":
                still = set(res.failed_items) & rec["new_red"] if res.status in ("fail", "pass") else set(rec["new_red"])
                if res.status == "pass" or not still:
                    store.add_info_event(c, "flaky_retry", j.branch,
                                         "計時類項目第一次紅、同一個提交單獨重跑綠，算抖動放過：" + ",".join(sorted(rec["new_red"])))
                    store.apply_event(c, j.branch, Event.SELFTEST_PASS)
                else:
                    rec2 = dict(rec, new_red=still, mode="main")   # 還是紅：接著照原本流程（在乾淨 main 上確認是不是 main 自己紅）
                    if self.cfg.recheck_red:
                        self._rc_wait[j.branch] = rec2
                    else:
                        why = "自測紅：" + ",".join(sorted(still))
                        store.apply_event(c, j.branch, Event.SELFTEST_FAIL, reject_reason=why)
                        store.add_event(c, "rejected", j.branch, why)
                return
            main_red = (set(res.failed_items) & rec["new_red"]) if res.status in ("fail", "pass") else set()
            if rec.get("mode") != "retry" and res.status in ("pass", "fail") and not self._is_staging_card(j.branch):
                # 在乾淨 main 上單獨重跑這些紅項：過了記一遍（湊滿兩遍清 main 紅標記），還紅歸零（下面 _declare 也會歸零）
                self._note_main_pass(getattr(j, "base_sha", None) or self.main, set(rec.get("new_red") or ()),
                                     set(res.failed_items or ()),
                                     f"recheck#{j.run_id}" if getattr(j, "run_id", None) else "recheck")
            import re
            pats = list(self.cfg.main_red_ignore)
            if self.cfg.gate_registry_dir:         # 登記檔標 gate:false 的店（施工中、每晚才跑）：項目名含店 id 的不擋
                try:
                    pats += [r"(?<![a-z0-9])" + re.escape(x) + r"(?![a-z0-9])"
                             for x in self.repo.nongate_ids(self.main, self.cfg.gate_registry_dir)]
                except Exception:
                    pass
            gate_red = {i for i in main_red if not any(re.search(p, i) for p in pats)}
            if gate_red and self._is_staging_card(j.branch):
                gate_red = set()               # TOOL-STAGING-BRANCH：紅在 staging 底上，不宣告 main 自己紅、不擋主線批次
            if gate_red:                       # 只有範圍內（沒被 policy.main_red_ignore 排除）的項目才算「main 自己紅」並擋批次
                self._declare_main_red(gate_red, j.branch)
            ignored = main_red - gate_red
            if ignored and not self._is_staging_card(j.branch):   # 範圍外的：寫進這個 main 的基準（批測才不會當成新紅），但不宣告 main 紅、不擋批次
                for layer in ("gate", "selftest"):
                    b = store.get_baseline(c, self.main, layer) or set()
                    store.set_baseline(c, self.main, layer, b | ignored, copied=True)
                store.add_info_event(c, "main_red_ignored", j.branch, "乾淨 main 上也紅但在 main_red_ignore 範圍外，只記錄、不擋：" + ",".join(sorted(ignored)))
            remaining = rec["new_red"] - main_red
            if remaining:
                why = "自測紅：" + ",".join(sorted(remaining))
                store.apply_event(c, j.branch, Event.SELFTEST_FAIL, reject_reason=why)
                store.add_event(c, "rejected", j.branch, why)
            else:
                store.add_info_event(c, "recheck_cleared", j.branch,
                                     "自測的紅項在乾淨 main 上也紅（" + ",".join(sorted(main_red)) + "），不算這張卡的錯")
                store.apply_event(c, j.branch, Event.SELFTEST_PASS)
