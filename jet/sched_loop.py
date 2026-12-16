"""direct_merge 工作流：直接合入、背景 loop 與二分找兇手、每日完整層、現況快照、main 自己紅。純搬移自 scheduler.py。"""
import json
import logging
import os
import re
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


class LoopMixin:
    # ---------- direct_merge 工作流：自測綠就直接合，背景 loop 測最新 main、紅了二分找兇手 ----------
    def _direct_merge_step(self):
        c = self.con
        rows = [r for r in store.list_branches(c, S.QUEUED.value) if not self._direct_docs(r)]
        rows.sort(key=lambda r: (-r["prio_override"], self._board_prio(r["name"]), r["queued_at"] or 0, r["name"]))
        if not rows or not self._repull():
            return
        for r in rows:
            r = store.get_branch(c, r["name"])
            if r is None or r["state"] != S.QUEUED.value or r["parent"] is not None:
                continue                                   # 父卡還沒合：等它合完（_after_merge 會把子卡脫離）
            if self._approved_sha_mismatch(r):
                self._note_approved_mismatch(r)
                continue                                   # 要合的版本不是放行版本：留在待處理，不合入
            if not self._approved(r) or not self._tracked_ok(r["name"]) or r["name"] in self._blocked \
                    or self._blocked_by_main_red(r):
                continue
            main = self.repo.main_sha()
            res = self.repo.stack(main, [(r["name"], r["head_sha"])])
            if len(res.kept) != 1:
                why = "壓合結果是空的（內容已在 main？不合入，避免標成已合入卻沒有內容）" if getattr(res, "empty", None) else \
                    self._stack_why(res, 0, "疊不上 main（撞檔）")
                store.apply_event(c, r["name"], Event.CONFLICT_MAIN, reject_reason=why)
                store.add_event(c, "conflict", r["name"], "直接合入前" + why)
                continue
            new = res.prefixes[0]
            store.apply_event(c, r["name"], Event.BATCH_START)
            try:
                self.repo.fast_forward_main(new, main)
            except MainMoved:
                store.apply_event(c, r["name"], Event.BATCH_DEFERRED)
                return
            store.apply_event(c, r["name"], Event.BATCH_MERGED, merged_sha=new)
            self._after_merge([r["name"]], new, None, main)
            self.main = new

    SNAPSHOT_MAX = 500
    SNAPSHOT_MERGED_S = 7200      # 快照裡保留最近合入的分支多久
    NIGHTLY_MAX_ITEMS = 100
    NIGHTLY_INFRA_TRIES = 3
    NIGHTLY_RETRY_S = 600

    def _nightly_step(self):
        """外層：只有「到點、湊不齊核、還在等」這一種情況才保留等待戳，其他任何提早離開（已跑過、不到點、已有工作在跑、缺引擎）都歸零。"""
        if not self._nightly_step_inner():
            self._nightly_wait_since = None
            return
        t = getattr(self, "_nightly_wait_since", None)
        if t is not None and self.clock() - t > self.NIGHTLY_WAIT_S + self.NIGHTLY_GIVEUP_S:     # 暫停自測也湊不齊核（核池比要的小之類）：放棄今天
            now = self.clock()
            store.set_meta(self.con, "nightly_day", time.strftime("%Y-%m-%d", time.localtime(now)))
            store.emit(self.con, "full_result", None, {"main_sha": self.main, "started_at": now, "finished_at": now, "total": 0, "red": [],
                                                       "timeouts": [], "skipped": "未測：核不足（等了太久湊不齊完整層要的核）",
                                                       "since_green": None}, force=True)
            self._nightly_wait_since = None

    def _nightly_step_inner(self) -> bool:
        """每日完整層（NIGHT-01）：到設定的時刻，對 main 最新版跑 full 層一次，結果送 full_result。
        一天只開一次（開跑時就記日期，換版接管時由 _adopt_runs 接手收結果）；基礎設施錯誤最多重試 NIGHTLY_INFRA_TRIES 次。
        紅了只記錄：不擋 main、不二分、不動任何分支。"""
        at = self.cfg.nightly_at
        if not at or any(j.kind == "nightly" for j in self.jobs.values()):
            return False
        now = self.clock()
        lt = time.localtime(now)
        today = time.strftime("%Y-%m-%d", lt)
        hh, mm = int(at[:2]), int(at[3:])
        if (lt.tm_hour, lt.tm_min) < (hh, mm) or store.get_meta(self.con, "nightly_day") == today:
            return False
        if now < float(store.get_meta(self.con, "nightly_retry_at", "0") or 0):
            return False
        cores = self.cfg.nightly_cores or self.cfg.batch_cores
        to = self.cfg.nightly_timeout_s or self.cfg.batch_timeout_s
        main = self.main
        missing = [p for p in self.cfg.nightly_require if not os.path.exists(os.path.expanduser(p))]
        if missing:                                   # 測試引擎不在：記「未測」就結束，不產生假紅
            store.set_meta(self.con, "nightly_day", today)
            store.emit(self.con, "full_result", None, {"main_sha": main, "started_at": now, "finished_at": now, "total": 0, "red": [],
                                                       "timeouts": [], "skipped": "未測：缺少 " + "、".join(os.path.basename(m) for m in missing),
                                                       "since_green": None}, force=True)
            return False
        if self._launch("nightly", "full", main, cores, to, base_sha=main, head_sha=main):
            store.set_meta(self.con, "nightly_day", today)
            return False
        if getattr(self, "_nightly_wait_since", None) is None:
            self._nightly_wait_since = now                # 到點但湊不齊核：記下開始等的時間（等太久就暫停派新自測，讓核空出來）
        return True

    NIGHTLY_WAIT_S = 1800
    NIGHTLY_GIVEUP_S = 3600

    def _nightly_starving(self) -> bool:
        """每日完整層到點後等了超過 NIGHTLY_WAIT_S 還湊不齊核：回 True，暫停派新自測，讓正在跑的自測跑完把核讓出來。"""
        t = getattr(self, "_nightly_wait_since", None)
        return t is not None and self.clock() - t > self.NIGHTLY_WAIT_S

    def _on_nightly(self, j, res):
        c = self.con
        if res.status in ("infra", "cancelled"):
            n = int(store.get_meta(c, "nightly_infra", "0") or 0) + 1
            store.set_meta(c, "nightly_infra", str(n))
            if n < self.NIGHTLY_INFRA_TRIES:                                # 基礎設施錯誤或被取消（換版、停機）：今天重排
                store.set_meta(c, "nightly_day", "")
                store.set_meta(c, "nightly_retry_at", str(self.clock() + self.NIGHTLY_RETRY_S))
                return
        store.set_meta(c, "nightly_infra", "0")
        r = c.execute("SELECT started_at, finished_at, report_path, log_path FROM runs WHERE id=?", (j.run_id,)).fetchone()
        total, red, timeouts = 0, [], []
        try:
            with open(r["report_path"], encoding="utf-8") as f:
                items = json.load(f)["items"]
            total = len(items)
            sums = executor.read_report_summaries(r["report_path"])
            for it in items:
                name = str(it.get("id"))
                ent = {"item": name, "summary": sums.get(name, "")[:800]}
                if it.get("status") == "fail" and len(red) < self.NIGHTLY_MAX_ITEMS:
                    red.append(ent)
                elif it.get("status") == "timeout" and len(timeouts) < self.NIGHTLY_MAX_ITEMS:
                    timeouts.append(ent)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            pass
        if res.status == "timeout" and not timeouts:      # 整輪逾時、報告也沒寫哪一項：帶名字記一筆
            ex = executor.failure_excerpt(r["log_path"], "") if r and r["log_path"] else ""
            timeouts.append({"item": "完整層整體逾時", "summary": ex[:800]})
        if res.status == "infra":
            red.append({"item": "基礎設施錯誤", "summary": "完整層測試沒跑起來（重試仍失敗）"})
        if res.status == "cancelled":
            red.append({"item": "完整層被取消", "summary": "完整層測試多次被取消（換版或停機），沒有完整結果"})
        if res.status == "fail" and not red and not timeouts:
            red.append({"item": "未知紅項", "summary": "測試失敗但報告沒列出紅項"})
        since = store.get_meta(c, "nightly_green_sha", "") or None
        if res.status == "pass" and not red and not timeouts:
            store.set_meta(c, "nightly_green_sha", j.head_sha)
        self._keep_nightly_logs(r)
        store.emit(c, "full_result", None, {"main_sha": j.head_sha, "started_at": r["started_at"], "finished_at": r["finished_at"] or self.clock(),
                                            "total": total, "red": red, "timeouts": timeouts, "since_green": since,
                                            "ok": res.status == "pass"}, force=True)

    def _keep_nightly_logs(self, r):
        """把完整層的 log 與報告複製到 state_dir/nightly/<日期>/，超過保留天數的日期資料夾刪掉。失敗不影響結果。"""
        try:
            root = os.path.join(self.cfg.state_dir, "nightly")
            day = os.path.join(root, time.strftime("%Y-%m-%d", time.localtime(self.clock())))
            os.makedirs(day, exist_ok=True)
            for k in ("log_path", "report_path"):
                if r[k] and os.path.exists(r[k]):
                    shutil.copy2(r[k], os.path.join(day, os.path.basename(r[k])))
            cut = time.strftime("%Y-%m-%d", time.localtime(self.clock() - self.cfg.nightly_keep_days * 86400))
            for n in os.listdir(root):
                if re.fullmatch(r"\d{4}-\d\d-\d\d", n) and n < cut:
                    shutil.rmtree(os.path.join(root, n), ignore_errors=True)
        except Exception:
            pass

    def _snapshot_step(self):
        """定期送現況快照（BD-06 規格，CARD_FLOW §7 state_snapshot）：排隊器管理中的每條分支的狀態、提交、放行版本、重測次數。
        跟一般事件走同一張有序的事件表，所以一定排在先前的 merged 等事件之後。送不出去不影響調度。"""
        every = self.cfg.snapshot_s
        if not every or every <= 0:
            return
        now = self.clock()
        last = getattr(self, "_snap_at", None)
        if last is not None and now - last < every:
            return
        self._snap_at = now
        try:
            # 管理中的分支，加上最近 SNAPSHOT_MERGED_S 秒內合入的：看板的「合併」事件萬一沒送到或被當成過期丟掉，
            # 看板能靠快照把卡對帳成已合併（否則會被誤報「放行超過 10 分鐘不在快照裡」）。
            allrows = store.list_branches(self.con)
            rows = [r for r in allrows if r["state"] != S.MERGED.value]
            rows += [r for r in allrows if r["state"] == S.MERGED.value and (r["updated_at"] or 0) >= store.now() - self.SNAPSHOT_MERGED_S]
            branches = [{"branch": r["name"], "state": r["state"], "commit": r["head_sha"],
                         "approved_sha": r["approved_sha"], "retest": r["retest"] or 0,
                         "reject_reason": r["reject_reason"]}
                        for r in rows[:self.SNAPSHOT_MAX]]
            # 清單上放行了、但排隊器沒在管的分支（例如純文件直接推進 main、分支已不存在）：放行的提交若已是 main 的祖先，
            # 在快照裡直接列成 merged，看板才不會一直報「放行版本不在快照」
            tracked = {r["name"] for r in allrows}
            for name, e in sorted((getattr(self, "_entries", None) or {}).items()):
                ap = e.get("approved_sha")
                if name in tracked or not ap or len(branches) >= self.SNAPSHOT_MAX:
                    continue
                if hasattr(self, "_sha_in_main") and self._sha_in_main(ap):
                    branches.append({"branch": name, "state": S.MERGED.value, "commit": ap, "approved_sha": ap,
                                     "retest": e.get("retest") or 0, "reject_reason": None})
            # 舊的快照一律刪掉只留最新一筆：看板連不上時不會一直堆，恢復後也只送一筆（已送出的不會再被讀）
            self.con.execute("DELETE FROM events WHERE kind='state_snapshot'")
            store.emit(self.con, "state_snapshot", None, {"at": now, "branches": branches}, force=True)
        except Exception as e:                      # 快照出錯不能影響調度
            log.warning("現況快照失敗：%r", e)

    def _wf_status(self, state, **kw):
        """workflow_status 事件（整份取代）：狀態變了才送。"""
        loop = {"state": state, "last_run_at": kw.get("last_run_at"), "last_result": kw.get("last_result"),
                "main_sha": kw.get("main_sha", self.main), "failed_items": kw.get("failed_items", []),
                "next_run_at": kw.get("next_run_at")}
        if state == "running":
            # 跑的時候 last_result／last_run_at 是「上一輪、別的 commit」的結果，不能當現在 main 的結果給人看（看板、通知、總指揮曾因此誤報 main 綠）：
            # 搬到 previous_*，last_* 回 null，並帶 running_sha 標明現在在測哪個 commit
            loop.update(previous_result=loop["last_result"], previous_run_at=loop["last_run_at"],
                        previous_sha=kw.get("previous_sha"), running_sha=loop["main_sha"],
                        last_result=None, last_run_at=None)
        d = {"mode": self.cfg.workflow_mode, "loop": loop}
        key = json.dumps(d, sort_keys=True, ensure_ascii=False)
        if store.get_meta(self.con, "wf_status") != key:
            store.set_meta(self.con, "wf_status", key)
            store.emit(self.con, "workflow_status", None, d, force=True)

    def _drop_docs_commits(self, cands):
        """二分／嫌疑名單去掉只改 *.md／docs/ 的提交（它們不可能讓測試變紅，也不用測）；讀不到檔案清單的提交留著。"""
        if not cands or not hasattr(self.repo, "commit_files"):
            return cands
        from .sched_common import docs_only_files
        keep = []
        for c in cands:
            try:
                files = self.repo.commit_files(c)
            except Exception:
                files = []
            if not docs_only_files(files):
                keep.append(c)
        return keep

    def _wf_prev(self):
        """上一筆 workflow_status 的 loop 部分（沒有或壞掉回空 dict）。"""
        try:
            loop = dict(json.loads(store.get_meta(self.con, "wf_status") or "{}").get("loop") or {})
        except (ValueError, AttributeError):
            return {}
        if loop.get("state") == "running":      # 跑的時候 last_* 被搬去 previous_*（見 _wf_status）：還原成「最近一次完成的結果」
            loop["last_result"] = loop.get("previous_result")
            loop["last_run_at"] = loop.get("previous_run_at")
        return loop

    def _loop_cfg(self):
        cores = self.cfg.loop_cores or self.cfg.batch_cores
        return cores, (self.cfg.loop_timeout_s or self.cfg.batch_timeout_s)

    # ---------- 背景整輪照 tree 沿用已全綠結果 ----------
    def _reuse_loop_plan(self, main, ncores, timeout_s):
        from . import reuse as _reuse
        if not getattr(self.cfg, "reuse_enabled", True):
            return None
        try:
            tree = self.repo.tree_hash_of(main)
            if not tree:
                return None
            tver = self._reuse_tver(main, ncores, timeout_s)
            dec = _reuse.plan_reuse(_reuse.DbReuseStore(self.con), self.repo, self.cfg,
                                    "gate", main, tree, [], tver,
                                    cmd=_reuse.expanded_cmd(self.cfg, "gate", ncores),
                                    allow_any_diff=True)
            if dec:
                dec["tree"] = tree
            return dec
        except Exception as e:
            log.warning("背景整輪沿用判斷失敗（照舊實跑）：%r", e)
            return None

    def _loop_reuse_blocked(self, main):
        """這些輪一律實跑、不准沿用：二分進行中、湊「連續 N 輪全綠」未滿、固定間隔到期。
        回阻擋原因（空字串＝可沿用）。"""
        if store.get_meta(self.con, "loop_bisect"):
            return "二分中"
        if (self.cfg.loop_rerun_green_until and store.get_meta(self.con, "loop_green") == main
                and self._loop_streak() < self.cfg.loop_rerun_green_until):
            return "湊連續綠輪"
        iv = getattr(self.cfg, "loop_interval_s", 0)
        if iv and self._loop_last_done() and self.clock() - self._loop_last_done() >= iv:
            return "固定間隔到期輪"
        return ""

    def _reuse_synth_loop_green(self, main, dec):
        """整輪沿用：不派工，合成一輪綠。合成綠不計入連續綠輪數（loop_streak 不動、
        loop_perf 的 result 給 None，看板 streak_green 只數 green 也不計這一輪）。"""
        from . import reuse as _reuse
        c = self.con
        tree = dec.get("tree") or ""
        lines = _reuse.reuse_lines(dec)
        n_reuse = len(dec.get("reusable") or {})
        detail = ("背景測試：主線沒有新紅項（" + "；".join(lines) +
                  f"，沿用 {n_reuse} 項＠tree {tree[:9]}，實跑 0 項）")
        store.set_meta(c, "loop_tested", main)
        store.set_meta(c, "loop_green", main)
        store.set_meta(c, "loop_bisect", "")
        store.set_meta(c, "loop_last_done_at", str(self.clock()))
        store.set_meta(c, "loop_reuse_tree", tree)          # 合成綠不動 loop_streak（不算進三連綠）
        store.set_meta(c, "loop_reuse_main", main)
        self._clear_hotfix_guard("背景整輪沿用判定全綠（內容與已綠版本相同）")
        self._set_baseline_all(main, set())
        store.emit(c, "loop_green", None, {"main_sha": main, "tree_hash": tree,
                                            "reused_items": n_reuse, "detail": detail}, force=True)
        store.emit(c, "loop_perf", None, {"main_sha": main, "tree_hash": tree, "perf": {
            "kind": "baseline", "result": None, "wall_s": 0.0, "cores": 0, "cpu_util": None,
            "items": len(dec.get("set", {}).get("items") or []), "top": [], "metrics": None},
            "detail": detail}, force=True)
        for ln in lines:
            store.add_info_event(c, "reuse", None, ln)
        self._wf_status("green", main_sha=main, last_run_at=self.clock(), last_result="green")

    def _loop_step(self):
        """背景 loop：一次只跑一個；先處理二分，沒有二分就測最新 main（測過的 main 不重測）。"""
        if not self.cfg.loop_enabled:
            return
        raw0 = store.get_meta(self.con, "loop_bisect")
        if raw0:
            try:
                st_a = json.loads(raw0)
            except ValueError:
                st_a = None
            if st_a and st_a.get("answered") and st_a.get("red_sha") != self.main:
                # 看板已回嫌疑、main 又往前走了（嫌疑卡的修正多半已合入）：不再二分，清掉二分狀態，下一輪對最新 main 跑一次閘門確認；
                # 還紅就用新的紅項重新處理，綠了就結案。已在跑的探測讓它跑完，結果丟掉。
                store.set_meta(self.con, "loop_bisect", "")
                store.set_meta(self.con, "loop_tested", "")
                store.add_info_event(self.con, "loop_regate", None, "嫌疑已回報、main 已前進：停止二分，改對最新 main 跑一次閘門確認")
        probes = [j for j in self.jobs.values() if j.kind == "loopprobe"]
        base_running = any(j.kind == "baseline" for j in self.jobs.values())
        par = max(1, self.cfg.loop_probe_parallel)
        can_more = False
        if probes and not base_running and len(probes) < par:      # 二分中還有空位：再開一個探測（JET-15）
            try:
                st0 = json.loads(store.get_meta(self.con, "loop_bisect") or "null")
            except ValueError:
                st0 = None
            can_more = bool(st0) and st0.get("phase") == "bisect" and not st0.get("queue") and st0["hi"] - st0["lo"] > 1
        if (probes or base_running) and not can_more:
            # 跑的時候只改 state：上一輪的結果與完成時間沿用（workflow_status 是整份取代，不沿用就會把看板的「最近結果」洗成 null，
            # 而且 last_run_at 每個 tick 都變，會每個 tick 送一筆；一輪 13 分鐘，一天上萬筆）
            prev = self._wf_prev()
            self._wf_status("bisecting" if store.get_meta(self.con, "loop_bisect") else "running",
                            last_run_at=prev.get("last_run_at"), last_result=prev.get("last_result"),
                            failed_items=prev.get("failed_items", []), main_sha=self.main,
                            previous_sha=prev.get("previous_sha") if prev.get("state") == "running" else prev.get("main_sha"))
            return
        if self._nightly_starving():
            return                            # 每日完整層等核太久：不啟動新的背景探測／基準，讓已在跑的跑完、核空出來
        cores, to = self._loop_cfg()
        raw = store.get_meta(self.con, "loop_bisect")
        if raw:
            st = json.loads(raw)
            if st.get("phase") == "triage":
                idx = self._loop_suspect_idx(st)
                if idx is not None:           # 看板回了嫌疑：只驗證一次（嫌疑提交與它前一個各跑一次紅項）
                    st["queue"] = [st["cands"][idx]] + ([st["cands"][idx - 1]] if idx > 0 else [])
                    st["phase"] = "verify"
                    st["answered"] = True
                    store.set_meta(self.con, "loop_bisect", json.dumps(st))
                elif self.clock() >= st.get("deadline", 0):
                    st["phase"] = "bisect"    # 逾時：改二分
                    store.set_meta(self.con, "loop_bisect", json.dumps(st))
                else:
                    self._wf_status("triage", main_sha=st.get("red_sha"), last_result="red", failed_items=st["items"])
                    return
            if st.get("queue"):
                nxt = st["queue"][0]
                if self._launch("loopprobe", "gate", nxt, cores, to, base_sha=nxt, head_sha=nxt):
                    st["queue"].pop(0)
                    store.set_meta(self.con, "loop_bisect", json.dumps(st))
                return
            if st["hi"] - st["lo"] <= 1:
                if not st.get("hi_ok"):       # 點名之前先對「兇手候選」自己重測一次：真的再紅才點名，沒再紅＝抖動（JET-12）
                    h = st["cands"][st["hi"]]
                    self._launch("loopprobe", "gate", h, cores, to, base_sha=h, head_sha=h)
                    return
                self._loop_conclude(st)
                return
            # 同時開最多 probe_parallel 個探測，平均分佈在 (lo, hi) 之間；par＝1 時就是原本的 (lo+hi)//2
            lo, hi = st["lo"], st["hi"]
            inflight = {j.head_sha for j in self.jobs.values() if j.kind == "loopprobe"}
            want = min(par, hi - lo - 1)
            targets = []
            for t in range(1, want + 1):
                idx = min(max(lo + (hi - lo) * t // (want + 1), lo + 1), hi - 1)
                if idx not in targets:
                    targets.append(idx)
            for idx in targets:
                sha = st["cands"][idx]
                if sha in inflight:
                    continue
                if len(inflight) >= par:
                    break
                if not self._launch("loopprobe", "gate", sha, cores, to, base_sha=sha, head_sha=sha):
                    break
                inflight.add(sha)
            return
        main = self.main
        blocked = self._loop_reuse_blocked(main)
        if (not blocked and store.get_meta(self.con, "loop_tested") == main
                and store.get_meta(self.con, "loop_reuse_main") == main):
            prev = self._wf_prev()       # 這顆 main 已合成綠（整輪沿用）：不再清 loop_tested 重派同一結果
            self._wf_status("green" if store.get_meta(self.con, "loop_green") == main else "idle", main_sha=main,
                            last_run_at=prev.get("last_run_at"), last_result=prev.get("last_result"),
                            failed_items=prev.get("failed_items", []))
            return
        if (store.get_meta(self.con, "loop_tested") == main and store.get_meta(self.con, "loop_green") == main
                and self.cfg.loop_rerun_green_until and self._loop_streak() < self.cfg.loop_rerun_green_until):
            store.set_meta(self.con, "loop_tested", "")          # 同一個 main 綠了但連續綠還不夠：再跑一輪（湊滿 N 輪停）
        if (store.get_meta(self.con, "loop_tested") == main and getattr(self.cfg, "loop_interval_s", 0)
                and self.clock() - self._loop_last_done() >= self.cfg.loop_interval_s):
            store.set_meta(self.con, "loop_tested", "")          # 固定間隔到：同一個 main 也再跑一輪背景整輪
        if store.get_meta(self.con, "loop_tested") != main:
            dec = None if blocked else self._reuse_loop_plan(main, cores, to)   # 二分／湊輪／間隔輪一律實跑
            _shadow = bool(getattr(self.cfg, "reuse_shadow", False) and dec is not None and dec.get("reusable"))
            if dec is not None and not dec.get("remaining") and not _shadow:
                self._reuse_synth_loop_green(main, dec)        # 整輪沿用：0 派工
                return
            if _shadow:
                self._shadow_remember(("loop", main), dec)     # 影子對照：仍實跑整輪，收工比對
            only = None
            if not _shadow and dec is not None and dec.get("reusable") and dec.get("remaining"):
                only = ",".join(sorted(dec["remaining"]))      # 部分沿用：只跑剩餘項
            if self._launch("baseline", "gate", main, cores, to, base_sha=main, only=only):
                if blocked:
                    store.set_meta(self.con, "loop_reuse_main", "")   # 這輪實跑，沿用合成綠的身分到此為止
            if only:
                from . import reuse as _reuse
                for _ln in _reuse.reuse_lines(dec):
                    store.add_info_event(self.con, "reuse", None, _ln + "（部分沿用，只跑剩餘項）")
        else:
            prev = self._wf_prev()
            self._wf_status("green" if store.get_meta(self.con, "loop_green") == main else "idle", main_sha=main,
                            last_run_at=prev.get("last_run_at"), last_result=prev.get("last_result"),
                            failed_items=prev.get("failed_items", []))

    def _loop_last_done(self) -> float:
        """上一輪 baseline 完成的時間（loop_last_done_at）；沒記過回 0。"""
        try:
            return float(store.get_meta(self.con, "loop_last_done_at", "0") or 0)
        except ValueError:
            return 0.0

    def _loop_baseline_due(self) -> bool:
        """現在要不要派一輪 baseline：main 還沒測過、湊綠輪數未滿、或距上次完成滿固定間隔。"""
        main = self.main
        if store.get_meta(self.con, "loop_reuse_main") == main and not self._loop_reuse_blocked(main):
            return False                                    # 已合成綠且本輪不需實跑：不再派同一結果
        if store.get_meta(self.con, "loop_tested") != main:
            return True
        if (store.get_meta(self.con, "loop_green") == main and self.cfg.loop_rerun_green_until
                and self._loop_streak() < self.cfg.loop_rerun_green_until):
            return True
        iv = getattr(self.cfg, "loop_interval_s", 0)
        return bool(iv and self.clock() - self._loop_last_done() >= iv)

    def _loop_elevated_kinds(self):
        """正在等核、且升到 normal 優先序的背景工作種類（回集合）：二分探測、湊綠輪數的重跑輪、
        距上次完成超過 max_stale_s 的 baseline。已在跑的種類不算（升優先只在等核時有意義）。"""
        out = set()
        if self.cfg.workflow_mode != "direct_merge" or not self.cfg.loop_enabled:
            return out
        running = {j.kind for j in self.jobs.values()}
        bisect_raw = store.get_meta(self.con, "loop_bisect") or ""
        bisect_st = None
        if bisect_raw:
            try:
                bisect_st = json.loads(bisect_raw)
            except ValueError:
                bisect_st = None
        # triage 階段只是在等看板回嫌疑（最久 triage_wait_s），這段時間沒有探測要派、也沒有 baseline 要開：
        # 這時不升優先、不封鎖，否則整台機器會被 hold 擋到全空（線上實例：背景小單等了約 15 分鐘）。
        if bisect_st and bisect_st.get("phase") in ("bisect", "verify") and "loopprobe" not in running:
            out.add("loopprobe")
        baseline_blocked_by_bisect = bool(bisect_st) and not (
            bisect_st.get("answered") and bisect_st.get("red_sha") != self.main)
        if not baseline_blocked_by_bisect and "baseline" not in running and self._loop_baseline_due():
            rerun = bool(self.cfg.loop_rerun_green_until
                         and store.get_meta(self.con, "loop_tested") == self.main
                         and store.get_meta(self.con, "loop_green") == self.main
                         and self._loop_streak() < self.cfg.loop_rerun_green_until)
            stale = bool(getattr(self.cfg, "loop_max_stale_s", 0)
                         and self.clock() - self._loop_last_done() > self.cfg.loop_max_stale_s)
            if rerun or stale:
                out.add("baseline")
        return out

    def _loop_streak(self):
        """連續整輪全綠的輪數（紅、抖動判定、出錯都歸零；同一個 sha 重跑也各算一輪）。"""
        try:
            return int(store.get_meta(self.con, "loop_streak") or 0)
        except ValueError:
            return 0

    def _loop_result(self, sha, res, summ=None):
        """對最新 main 的一次 gate 結果：沒有新紅就記為綠；有新紅就從上次綠的 main 到這個 sha 二分找兇手。"""
        c = self.con
        store.set_meta(c, "loop_tested", sha)
        new_red = set(res.failed_items) - self._known_red("gate", sha) if res.status != "pass" else set()
        if res.status == "pass" or not new_red:
            if res.status == "pass":
                self._clear_hotfix_guard("背景整輪零失敗全綠")   # 已知紅項還在時不解除守門
            store.set_meta(c, "loop_green", sha)
            store.set_meta(c, "loop_bisect", "")
            # 連續綠只算零失敗項的整輪（status pass）；沒有新紅但有已知紅的不算綠、斷連續
            store.set_meta(c, "loop_streak", str(self._loop_streak() + 1 if res.status == "pass" else 0))
            store.emit(c, "loop_green", None, {"main_sha": sha, "detail": "背景測試：主線沒有新紅項"}, force=True)
            self._wf_status("green", main_sha=sha, last_run_at=self.clock(), last_result="green")
            return
        store.set_meta(c, "loop_streak", "0")
        green = store.get_meta(c, "loop_green")
        cands = self.repo.commits_between(green, sha) if green and hasattr(self.repo, "commits_between") else []
        cands = self._drop_docs_commits(cands)
        store.emit(c, "loop_red", None, {"main_sha": sha, "failed_items": sorted(new_red), "detail": f"{len(cands)} 個提交待二分"}, force=True)
        self._wf_status("bisecting" if len(cands) > 1 else "red", main_sha=sha, last_run_at=self.clock(),
                        last_result="red", failed_items=sorted(new_red))
        if len(cands) > 1:
            st = {"items": sorted(new_red), "cands": cands, "lo": -1, "hi": len(cands) - 1, "phase": "bisect",
                  "queue": [], "red_sha": sha}
            if self.cfg.loop_triage == "code_first":
                st["phase"] = "triage"
                st["deadline"] = self.clock() + self.cfg.loop_triage_wait_s
                commits = []
                for cs in cands:
                    row = c.execute("SELECT name FROM branches WHERE merged_sha=? LIMIT 1", (cs,)).fetchone()
                    commits.append({"sha": cs, "branch": row["name"] if row else None,
                                    "subject": self.repo.commit_subject(cs) if hasattr(self.repo, "commit_subject") else ""})
                store.emit(c, "loop_triage", None, {
                    "main_sha": sha, "green_sha": green, "commits": commits, "deadline_at": st["deadline"],
                    "failed_items": [{"item_id": i, "summary": ((summ or {}).get(i) or "")[:1200]} for i in sorted(new_red)],
                    "detail": f"請先看代碼找嫌疑分支（{len(cands)} 個提交），{self.cfg.loop_triage_wait_s} 秒內回報，逾時改二分"}, force=True)
            store.set_meta(c, "loop_bisect", json.dumps(st))
        elif len(cands) == 1:
            # 只剩單一嫌疑提交也先對它自己重測一次紅項（和二分收尾同一條路：_loop_step 的 hi_ok 重測），再紅才點名、沒再紅＝抖動不開急修；
            # 一次的紅可能是偶發（機器忙、逾時類），不能單憑它就把一個提交釘成兇手
            store.set_meta(c, "loop_bisect", json.dumps({"items": sorted(new_red), "cands": cands, "lo": -1, "hi": 0,
                                                          "phase": "bisect", "queue": [], "red_sha": sha}))

    def _loop_suspect_idx(self, st):
        """看板在清單裡回報的嫌疑分支（要對上這次紅的 main）→ 它在候選提交裡的位置；沒有或對不上回 None。"""
        d = getattr(getattr(self.source, "drops", None), "suspect", None) if self.source is not None else None
        if not d or not str(st.get("red_sha", "")).startswith(d["main_sha"][:12]):
            return None
        row = self.con.execute("SELECT merged_sha FROM branches WHERE name=?", (d["branch"],)).fetchone()
        if row and row["merged_sha"] in st["cands"]:
            return st["cands"].index(row["merged_sha"])
        return None

    def _on_loopprobe(self, j, res):
        if res.status in ("infra", "timeout", "cancelled"):
            self._infra_retry("loopprobe")
            return
        raw = store.get_meta(self.con, "loop_bisect")
        if not raw:
            return
        st = json.loads(raw)
        if j.head_sha not in st["cands"]:
            return
        idx = st["cands"].index(j.head_sha)
        red = bool(set(res.failed_items) & set(st["items"])) if res.status != "pass" else False
        if idx == st["hi"]:
            if not red:
                # 兇手候選（hi）自己重測沒再紅＝抖動（機器忙、偶發），不是哪個提交的錯：結案成「不穩」，不點名（JET-12）
                self._loop_unstable(st)
                return
            st["hi_ok"] = True
        if red:
            st["hi"] = min(st["hi"], idx)
        else:
            st["lo"] = max(st["lo"], idx)
        store.set_meta(self.con, "loop_bisect", json.dumps(st))
        self._cancel_stale_probes(st)

    def _loop_reset(self, actor, how):
        """結束進行中的背景二分：清二分狀態與 loop_tested（下一輪對最新 main 重跑 gate），停掉還在跑的探測。沒有二分就不動。回傳有沒有重置。"""
        if not store.get_meta(self.con, "loop_bisect"):
            return False
        store.set_meta(self.con, "loop_bisect", "")
        store.set_meta(self.con, "loop_tested", "")
        store.set_meta(self.con, "loop_reuse_main", "")     # 沿用合成綠也一併清（重置就是要下一輪實跑）
        store.set_meta(self.con, "loop_reuse_tree", "")
        for rid, j in list(self.jobs.items()):
            if j.kind == "loopprobe":
                try:
                    self.executor.cancel(j.handle)
                except Exception as e:                      # 停探測失敗不能擋住重置本身（探測會自己結束，結果會被丟掉）
                    log.warning("重置二分：停探測 #%s 失敗：%r", rid, e)
                finally:
                    self._release_job(rid, "cancelled")
        store.audit(self.con, actor, "loop-reset", how)
        store.add_info_event(self.con, "loop_reset", None, f"{actor} 結束了背景二分，下一輪對最新 main 重跑閘門確認")
        return True

    def _cancel_stale_probes(self, st):
        """另一個探測讓區間縮小了：落在 (lo, hi] 之外的探測不用跑了，停掉把核還給別人（只有 probe_parallel>1 才會有）。"""
        for rid, j in list(self.jobs.items()):
            if j.kind != "loopprobe" or j.head_sha not in st["cands"]:
                continue
            idx = st["cands"].index(j.head_sha)
            if idx <= st["lo"] or idx > st["hi"]:
                try:
                    self.executor.cancel(j.handle)
                finally:
                    self._release_job(rid, "cancelled")

    def _loop_unstable(self, st):
        """二分結案：最後那個提交重測不紅。發 loop_green（detail 寫明抖動、unstable_items 列項目；不點名任何人，也不新增事件種類，看板不用改），狀態回綠，下一輪照常測最新 main。"""
        c = self.con
        sha = st["cands"][st["hi"]]
        store.emit(c, "loop_green", None, {"main_sha": sha, "unstable_items": st["items"],
                                           "detail": f"背景測試：{','.join(st['items'])[:300]} 在 {sha[:9]} 重測沒再紅，判為抖動（不點名）"}, force=True)
        store.set_meta(c, "loop_bisect", "")
        store.set_meta(c, "loop_green", sha)
        store.set_meta(c, "loop_streak", "0")                    # 抖動結案不算乾淨的一輪綠
        self._wf_status("green", main_sha=sha, last_run_at=self.clock(), last_result="green")

    def _loop_conclude(self, st):
        c = self.con
        sha = st["cands"][st["hi"]]
        row = c.execute("SELECT name FROM branches WHERE merged_sha=? LIMIT 1", (sha,)).fetchone()
        who = row["name"] if row else None
        hotfix_id = "HOTFIX-" + sha[:8]
        store.emit(c, "loop_culprit", who, {"culprit_branch": who, "culprit_commit": sha, "failed_items": st["items"],
                                            "main_sha": self.main, "hotfix_id": hotfix_id,
                                            "detail": f"背景測試找到兇手：提交 {sha[:9]}（{who or '不明分支'}）讓 {','.join(st['items'])[:300]} 變紅"}, force=True)
        self._wf_status("red", main_sha=self.main, last_result="red", failed_items=st["items"])
        store.set_meta(c, "loop_bisect", "")
        # 急修卡就是這裡開的（看板靠 loop_culprit 建 HOTFIX 卡）：立刻宣告 main 紅並立守門，
        # 證據（兇手提交重測仍紅）到手才宣告；守門不綁 main 版本，main 前進也不失效，
        # 直到背景整輪全綠證明修好、或總指揮 ack。非修紅燈的卡在此期間一律不合入。
        self._declare_main_red(set(st["items"]), who or sha[:9])
        self._declare_hotfix_guard(set(st["items"]), hotfix_id, sha, who)


    def _recent_merges(self, n=8) -> List[str]:
        rows = self.con.execute("SELECT name, docs_only FROM branches WHERE state='merged' ORDER BY updated_at DESC LIMIT ?",
                                (n,)).fetchall()
        return [r["name"] + ("（純文件）" if r["docs_only"] == 1 else "") for r in rows]

    def _main_red(self) -> Optional[dict]:
        """目前 main 自己有沒有被發現紅（跟 main 的版本綁在一起；main 一動就失效；人可以 ack）。"""
        raw = store.get_meta(self.con, "main_red")
        if not raw:
            return None
        try:
            d = json.loads(raw)
        except ValueError:
            return None
        return d if d.get("main") == self.main and not d.get("acked") else None

    def _declare_main_red(self, items: Set[str], trigger: str):
        mr = self._main_red() or {"main": self.main, "items": [], "fixers": {}, "at": self.clock()}
        new = sorted(set(items) - set(mr["items"]))
        mr["items"] = sorted(set(mr["items"]) | set(items))
        store.set_meta(self.con, "main_red", json.dumps(mr, ensure_ascii=False))
        for layer in ("gate", "selftest"):                    # 寫進這個 main 的基準（不算進歷史；main 一動就失效）
            b = store.get_baseline(self.con, self.main, layer) or set()
            store.set_baseline(self.con, self.main, layer, b | set(items), copied=True)
        self._maybe_pause_docs(set(items))
        if new:
            msg = (f"main 自己紅了：{'、'.join(mr['items'])}（{trigger} 的自測發現，在乾淨 main 上單獨重跑也紅）；"
                   f"最近合入：{'、'.join(self._recent_merges()) or '無'}。"
                   "這些紅項修好之前不會推任何批次進 main（能讓它們轉綠的卡除外）")
            log.error(msg)
            store.add_event(self.con, "queue_error", None, msg[:900])

    def _mark_fixer(self, name: str, head_sha: str):
        mr = self._main_red()
        if mr:
            mr["fixers"][name] = head_sha
            store.set_meta(self.con, "main_red", json.dumps(mr, ensure_ascii=False))
        g = self._hotfix_guard()
        if g:
            g.setdefault("fixers", {})[name] = head_sha
            store.set_meta(self.con, "hotfix_guard", json.dumps(g, ensure_ascii=False))

    def _hotfix_guard(self) -> Optional[dict]:
        """急修守門：背景循環點名兇手（同時開急修卡）時立下，main 前進不失效；
        背景整輪零失敗全綠或總指揮 ack 才解除。"""
        raw = store.get_meta(self.con, "hotfix_guard")
        if not raw:
            return None
        try:
            d = json.loads(raw)
        except ValueError:
            return None
        return d if d.get("items") else None

    def _declare_hotfix_guard(self, items: Set[str], hotfix_id: str, culprit_commit: str, culprit_branch: Optional[str]):
        g = self._hotfix_guard() or {"items": [], "fixers": {}, "at": self.clock()}
        g["items"] = sorted(set(g.get("items") or []) | set(items))
        g.setdefault("fixers", {})
        g["hotfix_id"] = hotfix_id
        g["culprit_commit"] = culprit_commit
        g["culprit_branch"] = culprit_branch
        g["at"] = self.clock()
        store.set_meta(self.con, "hotfix_guard", json.dumps(g, ensure_ascii=False))
        log.error("急修守門生效（%s）：紅項 %s 修好之前，只准合能讓它們轉綠的卡", hotfix_id, "、".join(g["items"]))

    def _clear_hotfix_guard(self, why: str):
        if self._hotfix_guard() is None:
            return
        store.set_meta(self.con, "hotfix_guard", "")
        store.add_info_event(self.con, "hotfix_cleared", None, "急修守門解除：" + why)

    def _blocked_by_main_red(self, r) -> bool:
        """main 自己紅著（自測宣告或急修守門）時，只有「自測時這些紅項是綠的」那個版本的卡可以進批／合入。"""
        mr = self._main_red()
        if mr and mr["fixers"].get(r["name"]) != r["head_sha"]:
            return True
        g = self._hotfix_guard()
        return bool(g) and (g.get("fixers") or {}).get(r["name"]) != r["head_sha"]
