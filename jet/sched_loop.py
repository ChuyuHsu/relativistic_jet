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
        if not rows or self._stacker.pending("direct") or not self._repull():
            return                                         # 疊單還在背景算：這一輪不合
        for r in rows:
            r = store.get_branch(c, r["name"])
            if r is None or r["state"] != S.QUEUED.value or r["parent"] is not None:
                continue                                   # 父卡還沒合：等它合完（_after_merge 會把子卡脫離）
            if not self._approved(r) or not self._tracked_ok(r["name"]) or r["name"] in self._blocked \
                    or self._blocked_by_main_red(r):
                continue
            if self._approved_sha_mismatch(r):
                self._note_approved_mismatch(r)
                continue                                   # 要合的版本不是放行版本：留在待處理，不合入
            if self._fresh_approved_mismatch(r):           # 合入當下現場再比一次（stack 前）
                continue
            # TOOL-STAGING-BRANCH：dev/stg/* 只在 STABILIZE 才收，收了合進 staging；不在穩定化印拒收行、卡留 queued
            if self._staging_blocked(r["name"]):
                continue
            if self._cycle_backmerge_hold(r["name"]) or self._wip_hold(r["name"]):
                continue                                   # TOOL-STAGING-CYCLE：回流撞檔只收 dev/backmerge-*；WIP 上限只收修卡
            main = self.repo.main_sha()
            target = self._route_target(r["name"])
            is_stg = target != getattr(self.cfg, "main_branch", "main")
            base = self._target_head_sha(r["name"]) if is_stg else main
            if is_stg and not base:
                log.info("STAGING_MERGE refused=no_remote_staging card=%s", r["name"])   # 遠端還沒建 staging：不出錯、先不合
                continue
            res = self._stack_direct(base, [(r["name"], r["head_sha"])])
            if res is None:
                return                                     # 交給背景算了：好了再合，後面的卡不插隊
            if len(res.kept) != 1:
                why = "壓合結果是空的（內容已在 main？不合入，避免標成已合入卻沒有內容）" if getattr(res, "empty", None) else \
                    self._stack_why(res, 0, "疊不上 %s（撞檔）" % target)
                store.apply_event(c, r["name"], Event.CONFLICT_MAIN, reject_reason=why)
                store.add_event(c, "conflict", r["name"], "直接合入前" + why)
                continue
            new = res.prefixes[0]
            store.apply_event(c, r["name"], Event.BATCH_START)
            try:
                if is_stg:      # 不准 force：push_branch_ff 只快轉、遠端頭必須還是預期的 staging 頭
                    self.repo.push_branch_ff(new, target, base)
                else:
                    self.repo.fast_forward_main(new, main)
            except MainMoved:
                store.apply_event(c, r["name"], Event.BATCH_DEFERRED)
                return
            except Exception as e:
                if not is_stg:
                    raise                                  # 主線照舊：只有 MainMoved 延後，其他錯照原本往外丟（一審 1）
                store.apply_event(c, r["name"], Event.BATCH_DEFERRED)   # 推 staging 失敗（含遠端頭已動）：下一輪重試，不硬推
                store.add_event(c, "queue_error", r["name"], f"推 staging 失敗：{e!r}"[:300])
                log.warning("STAGING_MERGE push_fail card=%s why=%r", r["name"], e)
                return
            store.apply_event(c, r["name"], Event.BATCH_MERGED, merged_sha=new)
            if is_stg:
                self._after_staging_merge([r["name"]], new)
            else:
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
        dsk = getattr(self, "disk", None)
        blocked = kw.get("blocked", getattr(dsk, "blocked_info", None))   # blocked: disk（超額排隊等太久）一起給看板，恢復時回 None
        d = {"mode": self.cfg.workflow_mode, "loop": loop, "blocked": blocked}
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

    def _loop_step(self):
        """背景 loop：一次只跑一個；先處理二分，沒有二分就測最新 main（測過的 main 不重測）。"""
        if not self.cfg.loop_enabled:
            return
        if self._cycle_round_on_staging():
            return                            # TOOL-STAGING-CYCLE（ROUND-TARGET）：全量／穩定化期間整輪跑 staging，main 的整輪先讓出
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
        raw1 = store.get_meta(self.con, "loop_bisect")
        if raw1:
            try:
                st_b = json.loads(raw1)
            except ValueError:
                st_b = None
            if st_b and not st_b.get("docs_filtered") and hasattr(self.repo, "commit_files"):
                # 二分進行中：只動文件的提交不可能讓測試變紅，把它們從候選名單去掉（每個狀態只做一次，之後記 docs_filtered 不再逐 tick 讀 git）
                filtered, dropped = self._drop_docs_from_bisect(st_b)
                if filtered is None:
                    store.set_meta(self.con, "loop_bisect", "")
                    store.set_meta(self.con, "loop_tested", "")
                    for rid, j in list(self.jobs.items()):
                        if j.kind == "loopprobe":
                            try:
                                self.executor.cancel(j.handle)
                            except Exception:
                                pass
                            finally:
                                self._release_job(rid, "cancelled")
                    msg = f"二分候選 {dropped} 個全是只改文件的提交，跳過二分、不開探測"
                    log.info(msg)
                    store.add_info_event(self.con, "loop_bisect_docs_dropped", None, msg)
                else:
                    filtered["docs_filtered"] = True
                    store.set_meta(self.con, "loop_bisect", json.dumps(filtered))
                    if dropped:
                        msg = f"二分候選去掉 {dropped} 個只改文件的提交（剩 {len(filtered['cands'])} 個）"
                        log.info(msg)
                        store.add_info_event(self.con, "loop_bisect_docs_dropped", None, msg)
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
                if self._launch("loopprobe", "gate", nxt, cores, to, base_sha=nxt, head_sha=nxt, only=",".join(st["items"])):
                    st["queue"].pop(0)
                    store.set_meta(self.con, "loop_bisect", json.dumps(st))
                return
            if st["hi"] - st["lo"] <= 1:
                if not st.get("hi_ok"):       # 點名之前先對「兇手候選」自己重測一次：真的再紅才點名，沒再紅＝抖動（JET-12）
                    h = st["cands"][st["hi"]]
                    self._launch("loopprobe", "gate", h, cores, to, base_sha=h, head_sha=h, only=",".join(st["items"]))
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
                if not self._launch("loopprobe", "gate", sha, cores, to, base_sha=sha, head_sha=sha,
                                    only=",".join(st["items"])):
                    break
                inflight.add(sha)
            return
        main = self.main
        if self._round_on():
            # TOOL-ROUND-HEAVY 一輪接一輪：同頭不重跑（不看 interval_s／湊綠輪數）；新頭在上一輪全部完成、沒有待合卡（或防餓死到）時馬上開
            if store.get_meta(self.con, "loop_tested") != main and self._round_may_start(main):
                if self._launch("baseline", "gate", main, cores, to, base_sha=main):
                    self._round_started(main)
                return
            prev = self._wf_prev()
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
            self._launch("baseline", "gate", main, cores, to, base_sha=main)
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
        if not baseline_blocked_by_bisect and "baseline" not in running and self._round_on():
            if self._round_force_due():
                out.add("baseline")       # TOOL-ROUND-HEAVY 防餓死：下一個空檔一定開一輪（暫停派新自測、等正在跑的讓出核）
            return out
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

    def _drop_docs_from_bisect(self, st):
        """已存的二分狀態再過濾一次只動文件的候選（舊版排的、或狀態存進來時還沒過濾到）。

        回 (新狀態或 None, 去掉幾個)。None＝候選全是文件提交（或區間裡只剩文件提交），
        呼叫端清掉二分狀態、不開探測。lo／hi 照「culprit 在 (lo, hi]」的語意對映到新名單：
        hi 本身是文件提交時，紅只能是 hi 之前某個非文件提交造成的，hi 收斂到它之前最後一個候選。
        """
        cands = list(st.get("cands") or [])
        if not cands or not hasattr(self.repo, "commit_files"):
            return st, 0
        from .sched_common import docs_only_files
        keep = []
        for i, c in enumerate(cands):
            try:
                files = self.repo.commit_files(c)
            except Exception:
                files = []
            if not docs_only_files(files):
                keep.append(i)
        dropped = len(cands) - len(keep)
        if not dropped:
            return st, 0
        if not keep:
            return None, dropped
        pos = {old: new for new, old in enumerate(keep)}
        lo_old = st.get("lo", -1)
        lo = max([pos[i] for i in keep if i <= lo_old], default=-1)
        hi_old = st.get("hi", len(cands) - 1)
        if hi_old in pos:
            hi = pos[hi_old]
        else:
            before = [pos[i] for i in keep if i < hi_old]
            hi = max(before) if before else -1
        if hi <= lo:
            return None, dropped
        out = dict(st, cands=[cands[i] for i in keep], lo=lo, hi=hi,
                   queue=[q for q in (st.get("queue") or []) if q in {cands[i] for i in keep}])
        return out, dropped

    # ---- 逐項起點（TOOL-JET-BISECT-ITEM-START）：主線每輪不是每項都打，「整輪沒有新紅」不代表這一項打過而且過了 ----
    def _item_times_on(self) -> bool:
        """有設 commands.times_file 才知道每輪真的跑了哪幾項；沒設就沒得查，起點照舊用 loop_green。"""
        return bool(self.cfg.times_file)

    def _item_ran(self, run_id, names) -> bool:
        """這次 run 有沒有真的跑到這一項：item_times 有沒有它的列（names＝項目名，加上報告裡它所屬的工作名）。"""
        q = ",".join("?" * len(names))
        return self.con.execute(f"SELECT 1 FROM item_times WHERE run_id=? AND item IN ({q}) LIMIT 1",
                                (run_id, *names)).fetchone() is not None

    def _item_start(self, sha, item, names):
        """往回找最近一次「跑了這一項、而且它沒紅」的主線整輪，回那個提交；沒打過、或那個提交不在 sha 的歷史上回 None。"""
        c = self.con
        rows = c.execute("SELECT id, status, commit_sha, report_path FROM runs WHERE kind='baseline' "
                         "AND status IN ('pass','fail') ORDER BY id DESC").fetchall()
        cur = next((x["id"] for x in rows if x["commit_sha"] == sha), None)      # 這次紅的那一輪自己不算
        for x in rows:
            if x["id"] == cur or not self._item_ran(x["id"], names):
                continue
            if x["status"] == "fail":
                known = store.get_baseline(c, x["commit_sha"], "gate")
                rep = executor.read_report(x["report_path"]) if x["report_path"] else None
                if (known is None and rep is None) or item in (known or ()) or item in (rep or ()):
                    continue                  # 這項在那輪是紅的；或那輪有紅、卻查不到是哪幾項，不能當它過了
            start = x["commit_sha"]
            return start if self.repo.is_ancestor(start, sha) else None
        return None

    def _loop_candidates(self, sha, new_red, res):
        """每個新紅項各自找起點，候選從最早的起點算到 sha。回 (起點, 候選提交, 有起點的項, 沒起點的項)。"""
        between = getattr(self.repo, "commits_between", None)
        items = sorted(new_red)
        names = {i: [i] for i in items}
        if not self._item_times_on():
            green = store.get_meta(self.con, "loop_green")
            return green, (between(green, sha) if green and between else []), items, []
        for x in getattr(res, "item_results", None) or ():     # 逐項耗時檔記的是工作名，紅項是結果名：報告有對照就兩個名字都認
            i, job = x.get("result_name"), x.get("item")
            if i in names and job and job not in names[i]:
                names[i].append(job)
        green, cands, have, lost = None, [], [], []
        for i in items:
            start = self._item_start(sha, i, names[i])
            if start is None:
                lost.append(i)
                continue
            have.append(i)
            got = between(start, sha) if between else []
            if green is None or len(got) > len(cands):
                green, cands = start, got
        return green, cands, have, lost

    def _loop_result(self, sha, res, summ=None):
        """對最新 main 的一次 gate 結果：沒有新紅就記為綠；有新紅就從「紅的那幾項上次真的打過且過了」的提交到這個 sha 二分找兇手。"""
        c = self.con
        store.set_meta(c, "loop_tested", sha)
        new_red = set(res.failed_items) - self._known_red("gate", sha) if res.status != "pass" else set()
        if res.status == "pass" or not new_red:
            store.set_meta(c, "loop_green", sha)
            store.set_meta(c, "loop_bisect", "")
            # 連續綠只算零失敗項的整輪（status pass）；沒有新紅但有已知紅的不算綠、斷連續
            store.set_meta(c, "loop_streak", str(self._loop_streak() + 1 if res.status == "pass" else 0))
            store.emit(c, "loop_green", None, {"main_sha": sha, "detail": "背景測試：主線沒有新紅項"}, force=True)
            self._wf_status("green", main_sha=sha, last_run_at=self.clock(), last_result="green")
            return
        store.set_meta(c, "loop_streak", "0")
        green, cands, items, lost = self._loop_candidates(sha, new_red, res)
        n_cands_raw = len(cands)
        cands = self._drop_docs_commits(cands)
        if n_cands_raw and not cands:
            # 候選全是只動文件的提交：不可能讓測試變紅，不排二分（狀態清掉避免舊二分殘留），下一輪對最新 main 重跑確認
            detail = f"候選 {n_cands_raw} 個提交全是只動文件的，跳過二分"
            store.set_meta(c, "loop_bisect", "")
        else:
            detail = f"{len(cands)} 個提交待二分"
        if lost:                              # 找不到起點的項：只報紅，不二分、不點名
            note = f"{'、'.join(lost)} 之前沒有打過，找不到起點"
            detail = f"{detail}；{note}" if items else note
            if not items:
                store.set_meta(c, "loop_bisect", "")
        store.emit(c, "loop_red", None, {"main_sha": sha, "failed_items": sorted(new_red), "detail": detail}, force=True)
        self._wf_status("bisecting" if len(cands) > 1 else "red", main_sha=sha, last_run_at=self.clock(),
                        last_result="red", failed_items=sorted(new_red))
        if len(cands) > 1:
            st = {"items": items, "cands": cands, "lo": -1, "hi": len(cands) - 1, "phase": "bisect",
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
                    "failed_items": [{"item_id": i, "summary": ((summ or {}).get(i) or "")[:1200]} for i in items],
                    "detail": f"請先看代碼找嫌疑分支（{len(cands)} 個提交），{self.cfg.loop_triage_wait_s} 秒內回報，逾時改二分"}, force=True)
            store.set_meta(c, "loop_bisect", json.dumps(st))
        elif len(cands) == 1:
            # 只剩單一嫌疑提交也先對它自己重測一次紅項（和二分收尾同一條路：_loop_step 的 hi_ok 重測），再紅才點名、沒再紅＝抖動不開急修；
            # 一次的紅可能是偶發（機器忙、逾時類），不能單憑它就把一個提交釘成兇手
            store.set_meta(c, "loop_bisect", json.dumps({"items": items, "cands": cands, "lo": -1, "hi": 0,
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
        if not red and self._item_times_on():
            got = {x.get("result_name") for x in res.item_results or ()}
            missed = [i for i in st["items"] if i not in got]
            if missed:
                # 報告裡沒有紅項＝沒量到，不是綠：不動 lo、不結抖動。同一個提交重排一次，還是沒有就結案不點名。
                # 測試本身有跑起來，不算基礎設施錯誤，不碰會讓排隊器暫停的那個次數
                if j.head_sha in st.setdefault("unmeasured", []):
                    self._loop_unmeasured(st, j.head_sha, missed)
                    return
                st["unmeasured"].append(j.head_sha)
                store.set_meta(self.con, "loop_bisect", json.dumps(st))
                log.warning("二分探測 %s 的報告裡沒有 %s，同一個提交再排一次", j.head_sha[:9], ",".join(missed))
                return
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

    def _loop_unmeasured(self, st, sha, missed):
        """二分結案：同一個提交探測兩次，報告裡都沒有紅的那幾項。main 還是紅的，不推 loop_green、不點名，下一次 main 往前照常測。"""
        c = self.con
        store.add_info_event(c, "loop_unmeasured", None, f"背景測試：{','.join(missed)[:300]} 在 {sha[:9]} 探測兩次都沒打到，量不到，不點名")
        store.set_meta(c, "loop_bisect", "")
        self._wf_status("red", main_sha=st["red_sha"], last_run_at=self.clock(), last_result="red", failed_items=st["items"])
        for rid, k in list(self.jobs.items()):               # 同時在跑的其他探測沒用了
            if k.kind == "loopprobe":
                try:
                    self.executor.cancel(k.handle)
                finally:
                    self._release_job(rid, "cancelled")

    def _loop_conclude(self, st):
        c = self.con
        sha = st["cands"][st["hi"]]
        row = c.execute("SELECT name FROM branches WHERE merged_sha=? LIMIT 1", (sha,)).fetchone()
        who = row["name"] if row else None
        store.emit(c, "loop_culprit", who, {"culprit_branch": who, "culprit_commit": sha, "failed_items": st["items"],
                                            "main_sha": self.main, "hotfix_id": "FIX-LOOP-" + sha[:8],   # 欄位名照舊（看板以此開卡）；重測試紅開一般修卡，不當 HOTFIX 插隊
                                            "detail": f"背景測試找到兇手：提交 {sha[:9]}（{who or '不明分支'}）讓 {','.join(st['items'])[:300]} 變紅"}, force=True)
        self._wf_status("red", main_sha=self.main, last_result="red", failed_items=st["items"])
        store.set_meta(c, "loop_bisect", "")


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

    MAINRED_CLEAR_PASSES = 2       # 同一項在現 main 頭連續重跑幾次全過，就清掉該項的 main 紅標記

    def _mainred_pass_state(self):
        try:
            d = json.loads(store.get_meta(self.con, "mainred_pass") or "{}")
        except ValueError:
            return {}
        return d if isinstance(d, dict) else {}

    def _reset_mainred_pass(self, items):
        """宣告（或再次宣告）紅項時，把這些項的「連續過」計數歸零：它們剛在 main 上紅過，不能拿更早的過次數湊兩遍。"""
        st = self._mainred_pass_state()
        if st.get("main") == self.main and st.get("items"):
            kept = {k: v for k, v in st["items"].items() if k not in set(items)}
            store.set_meta(self.con, "mainred_pass", json.dumps({"main": self.main, "items": kept}, ensure_ascii=False) if kept else "")

    def _note_main_pass(self, sha, tested, failed, ref):
        """記一次「在現 main 頭上跑完」的結果，湊滿兩遍就清掉該項紅標記。

        tested＝這次真有測的項目（None＝整輪全測）；failed＝這次紅的項目。
        計數只認現 main 頭（sha 要等於現在的 main）：別的提交上過、或 main 已經前進，都不算。
        中途該項再紅就歸零，要重新連續兩遍。清掉時記一行 log（哪項、在哪兩張單過的）加一筆 main_red_cleared 事件。
        """
        if not sha or sha != getattr(self, "main", None):
            return
        raw = store.get_meta(self.con, "main_red")
        if not raw:
            return
        try:
            mr = json.loads(raw)
        except ValueError:
            return
        if not mr or mr.get("main") != sha or mr.get("acked") or not mr.get("items"):
            return
        failed = set(failed or ())
        st = self._mainred_pass_state()
        if st.get("main") != sha:
            st = {"main": sha, "items": {}}
        counts = st.get("items") or {}
        cleared = []
        for item in list(mr["items"]):
            if tested is not None and item not in tested:
                continue                                    # 這次沒測到這一項，不算過也不歸零
            ent = counts.get(item)
            if item in failed:
                if ent:
                    counts.pop(item, None)
                continue
            ent = {"n": (ent or {}).get("n", 0) + 1, "runs": list((ent or {}).get("runs") or []) + [ref]}
            counts[item] = ent
            if ent["n"] >= self.MAINRED_CLEAR_PASSES:
                cleared.append(item)
        if cleared:
            for item in cleared:
                ent = counts.pop(item, {})
                runs = ent.get("runs") or []
                mr["items"] = [i for i in mr["items"] if i != item]
                for layer in ("gate", "selftest"):          # 基準裡當初跟著寫進去的這項也拿掉，免得下次自測把它當已知紅放過
                    b = store.get_baseline(self.con, sha, layer)
                    if b and item in b:
                        store.set_baseline(self.con, sha, layer, b - {item}, copied=True)
                msg = f"main 紅項 {item} 在現 main {sha[:9]} 連續重跑全過（單號 {','.join(runs)}），清掉紅標記"
                log.info(msg)
                store.add_info_event(self.con, "main_red_cleared", None, msg)
            store.set_meta(self.con, "main_red", json.dumps(mr, ensure_ascii=False) if mr["items"] else "")
        store.set_meta(self.con, "mainred_pass", json.dumps({"main": sha, "items": counts}, ensure_ascii=False) if counts else "")

    def _declare_main_red(self, items: Set[str], trigger: str):
        mr = self._main_red() or {"main": self.main, "items": [], "fixers": {}, "at": self.clock()}
        new = sorted(set(items) - set(mr["items"]))
        mr["items"] = sorted(set(mr["items"]) | set(items))
        store.set_meta(self.con, "main_red", json.dumps(mr, ensure_ascii=False))
        self._reset_mainred_pass(set(items))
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

    def _blocked_by_main_red(self, r) -> bool:
        """main 自己紅著時，只有「自測時這些紅項是綠的」那個版本的卡可以進批。"""
        mr = self._main_red()
        return bool(mr) and mr["fixers"].get(r["name"]) != r["head_sha"]

    # ---------- 背景加項（TOOL-BG-FULL-NET，workflow.loop.extra） ----------
    # 狀態放 meta：bg_extra_pending＝{kind: 要跑的 main 頭}、bg_extra_done＝{kind: 已開跑過的頭}、
    # bg_extra_finished＝{kind: 已跑完的頭}。同頭不重排；main 換頭時舊頭還沒開跑的取消；
    # 優先序固定 background(3)，不進 _loop_elevated_kinds、不擋合入。
    # 對外三個掛點：_extra_step()（每 tick）、_launch_extra(spec, sha, only)、_extra_done(sha)。

    def _bg_extra_meta(self, key) -> dict:
        try:
            v = json.loads(store.get_meta(self.con, key) or "{}")
            return v if isinstance(v, dict) else {}
        except ValueError:
            return {}

    def _bg_extra_set(self, key, d) -> None:
        store.set_meta(self.con, key, json.dumps(d, sort_keys=True))

    def _extra_specs(self) -> list:
        """啟用的加項。per_job＝true 的一筆展開成每個工作名各一個（kind＝<kind>:<工作名>、group＝原 kind；TOOL-ROUND-HEAVY）。"""
        out = []
        for e in (getattr(self.cfg, "loop_extra", ()) or ()):
            if not e.get("enabled", True):
                continue
            if e.get("per_job"):
                out += [dict(e, kind=f"{e['kind']}:{n}", only=[n], group=e["kind"]) for n in e["only"]]
            else:
                out.append(dict(e, group=e["kind"]))
        return out

    def _bg_extra_queue(self, sha) -> None:
        """背景整輪對 sha 跑完（綠紅都算）：每個加項對同一個頭排一次（已排過或開跑過的不重排）。"""
        specs = self._extra_specs()
        if not specs or not sha:
            return
        pend, done = self._bg_extra_meta("bg_extra_pending"), self._bg_extra_meta("bg_extra_done")
        for e in specs:
            k = e["kind"]
            if done.get(k) == sha or pend.get(k) == sha:
                log.info("BG_EXTRA_DEDUP kind=%s sha=%s", k, sha)
                continue
            pend[k] = sha
        self._bg_extra_set("bg_extra_pending", pend)

    def _extra_running_kinds(self) -> set:
        return {j.extra_kind for j in self.jobs.values() if j.kind == "bgextra"}

    def _launch_extra(self, spec, sha, only) -> bool:
        """開一個背景加項工作（優先序 background、layer gate、{only}＝逗號串）；開不起來回 False。"""
        before = set(self.jobs)
        env = {"JET_ROUND_SHA": sha, "JET_ROUND_PREV_GREEN": store.get_meta(self.con, "round_green_sha") or ""}   # 輪次第二批 det 用
        if not self._launch("bgextra", "gate", sha, spec["cores"], spec["timeout_s"], base_sha=sha, head_sha=sha, only=only, env=env):
            return False
        for rid in set(self.jobs) - before:
            self.jobs[rid].extra_kind = spec["kind"]
            runs = self._bg_extra_meta("bg_extra_runs")        # {run id: 種類}：換版接管靠這張表認種類（FIX-JET-ADOPT-BGEXTRA）
            runs[str(rid)] = spec["kind"]
            self._bg_extra_set("bg_extra_runs", runs)
        log.info("BG_EXTRA_LAUNCH kind=%s sha=%s prio=%d only=%s n=1", spec["kind"], sha, 3, only)
        return True

    BG_EXTRA_REQUEUE_MAX = 2       # 同頭同種最多重排幾次，第 3 次記 cancelled 收掉（FIX-JET-ADOPT-BGEXTRA）

    def _round_unstick(self, specs) -> None:
        """自己脫困：一輪開著、閘門已測完這個頭、沒有加項在跑也沒有在排、卻還有種類沒跑完時處理。

        開著的頭就是現在的 main：把沒跑完的種類重新排一次（同頭同種最多重排 BG_EXTRA_REQUEUE_MAX 次，
        再來一次就記成 cancelled 收掉，摘要照實寫沒跑成、不算綠）。main 已換頭：放掉這輪（清 round_open），
        下一輪測新頭。條件不齊（閘門或加項還在跑、還有在排的、全部跑完了）什麼都不做。"""
        if not specs:
            return
        op = self._round_open() if hasattr(self, "_round_open") else None
        if op is None:
            return
        sha = op["sha"]
        if store.get_meta(self.con, "loop_tested") != sha:
            return                                           # 閘門還沒測完這個頭
        if any(j.kind == "baseline" and j.head_sha == sha for j in self.jobs.values()):
            return                                           # 閘門還在跑
        if self._extra_running_kinds():
            return                                           # 加項還在跑
        if self._bg_extra_meta("bg_extra_pending"):
            return                                           # 還有加項在排：照常走排程，不插手
        fin = self._bg_extra_meta("bg_extra_finished")
        missing = [k for k in specs if fin.get(k) != sha]
        if not missing:
            return
        if sha != self.main:
            store.set_meta(self.con, "round_open", "")       # 放掉這輪，下一輪測新頭（跟「閘門沒跑成就放掉」同一個道理）
            line = f"ROUND_UNSTICK sha={str(sha)[:9]} why=drop missing={len(missing)}"
            log.info(line)
            store.add_info_event(self.con, "round_unstick", None, line)
            return
        counts = self._bg_extra_meta("bg_extra_requeue") or {}       # {sha: {kind: 已重排次數}}
        by_sha = counts.get(sha) if isinstance(counts.get(sha), dict) else {}
        by_sha = dict(by_sha)
        pend = self._bg_extra_meta("bg_extra_pending")               # 上面已確認是空的
        last = None
        fin_changed = False
        for k in missing:
            n = int(by_sha.get(k) or 0)
            if n >= self.BG_EXTRA_REQUEUE_MAX:                       # 重排用完：記成 cancelled 收掉，讓這一輪收得掉
                fin[k] = sha
                fin_changed = True
                if last is None:
                    last = self._bg_extra_meta("bg_extra_last")
                last[k] = {"sha": sha, "status": "cancelled", "failed_items": [], "run_id": None}
                continue
            by_sha[k] = n + 1
            pend[k] = sha
        if fin_changed:
            self._bg_extra_set("bg_extra_finished", fin)
            self._bg_extra_set("bg_extra_last", last)
        if pend:
            self._bg_extra_set("bg_extra_pending", pend)
        counts[sha] = by_sha
        self._bg_extra_set("bg_extra_requeue", counts)
        line = f"ROUND_UNSTICK sha={str(sha)[:9]} why=requeue missing={len(missing)}"
        log.info(line)
        store.add_info_event(self.con, "round_unstick", None, line)

    def _extra_step(self) -> None:
        """排著的加項：頭已不是 main 的取消；是 main 的照 background 優先序開跑（有更優先的在等就讓）。"""
        specs = {e["kind"]: e for e in self._extra_specs()}
        self._round_unstick(specs)                                  # 卡住的一輪先自己脫困（要在「沒有排著就返回」之前）
        pend = self._bg_extra_meta("bg_extra_pending")
        if not pend:
            return
        running = self._extra_running_kinds()
        changed = False
        for k, sha in sorted(pend.items()):
            if k not in specs or (sha != self.main and not self._round_on()):   # 一輪接一輪時舊頭只在排新頭時被蓋掉（_bg_extra_queue），不在換頭當下砍
                log.info("BG_EXTRA_CANCEL kind=%s sha=%s main=%s", k, sha, self.main)
                del pend[k]
                changed = True
                continue
            if k in running:                   # 同種上一個頭還在跑：等它跑完再開（不搶核）
                continue
            if not self._launch_extra(specs[k], sha, ",".join(specs[k]["only"])):
                continue
            done = self._bg_extra_meta("bg_extra_done")
            done[k] = sha
            self._bg_extra_set("bg_extra_done", done)
            del pend[k]
            changed = True
        if changed:
            self._bg_extra_set("bg_extra_pending", pend)

    def _extra_done(self, sha) -> bool:
        """這個頭的背景加項是否全部跑完（啟用的每一筆都有一次對 sha 的結果）。"""
        fin = self._bg_extra_meta("bg_extra_finished")
        return all(fin.get(e["kind"]) == sha for e in self._extra_specs())

    def _on_bg_extra(self, rid, j, res) -> None:
        """加項跑完：逐項寫 item_results（source bg_extra:<kind>）；紅了發一則 bg_extra_red。不擋合入、不動基準與二分。"""
        runs = self._bg_extra_meta("bg_extra_runs")        # 收到結果就從接管表拿掉這一筆
        if str(rid) in runs:
            del runs[str(rid)]
            self._bg_extra_set("bg_extra_runs", runs)
        k = getattr(j, "extra_kind", None) or "unknown"
        if res.status != "cancelled":
            fin = self._bg_extra_meta("bg_extra_finished")
            fin[k] = j.head_sha
            self._bg_extra_set("bg_extra_finished", fin)
            last = self._bg_extra_meta("bg_extra_last")      # 每種最近一次結果（輪次摘要讀；紅項原行看 runs.log_path）
            last[k] = {"sha": j.head_sha, "status": res.status, "failed_items": sorted(res.failed_items or ()),
                       "run_id": rid}
            self._bg_extra_set("bg_extra_last", last)
        if res.status in ("pass", "fail"):
            self._post_item_results(j, res, source=f"bg_extra:{k}")
        if res.status in ("fail", "timeout"):
            items = sorted(res.failed_items or ()) or [res.status]
            store.emit(self.con, "bg_extra_red", None, {
                "main_sha": j.head_sha, "failed_items": items, "extra_kind": k,
                "detail": f"背景加項 {k} 對 main {str(j.head_sha)[:9]} 紅（{res.status}）：{','.join(items)[:300]}；不擋合入"}, force=True)
        log.info("BG_EXTRA_DONE kind=%s sha=%s status=%s", k, j.head_sha, res.status)
