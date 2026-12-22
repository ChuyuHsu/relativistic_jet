"""測試工作分支（docs/JOBS.md）：遠端推 `jetjob/<名>` 分支（尖端有 job.json），排隊器輪詢到就向資源池租核、
在那個提交的 worktree 跑指定指令，跑完把結果（結束碼、log 尾巴、指定關鍵字的行、小檔案）寫進結果分支，再刪掉工作分支。
同一條工作分支推新提交＝再跑一次。不需要登入開發機、不經人轉手。
"""
import fnmatch
import glob
import json
import logging
import os
import re
import signal
import queue
import subprocess
import threading
import time
import urllib.error
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

from . import leases as L
from . import store

log = logging.getLogger("jet")

SPEC_FILE = "job.json"
DEFAULT_CAPTURE = ["RESULT", "VERDICT", "FAIL", "SCRIPT ERROR", "PRESSURE_STAT"]
MAX_CAPTURE_LINES = 400
MAX_TAIL = 400
NAME_RE = re.compile(r"^[A-Za-z0-9._/-]{1,100}$")
MAX_NEW_PER_SCAN = 4         # 一次領單最多收幾張新單；剩下的下次領單（jobs_poll_s 後）再收
QUEUE_JOBS_PATH = "/api/queue/jobs"
QUEUE_JOBS_ACCEPTED_PATH = "/api/queue/jobs?include_accepted=1"   # 啟動重收看板 accepted 用（見 _fetch_board_jobs）
ACCEPTED_MAX_PAGES = 40     # 重收一輪最多翻幾頁（每頁 50 張 accepted）
CANCEL_FIRST_LOOKBACK_S = 24 * 3600   # 啟動第一輪問看板「多久以內取消的單」（本地等核的單最久等這麼久就夠）
CANCEL_OVERLAP_S = 120      # 之後每輪從看板上次回的 now 往前重疊這麼多秒，回報與領單交錯也不漏
START_WORKERS = 8            # 同時在背景建幾個 worktree。開一張單的大頭是 git worktree add 檢出整份遊戲（約 900 MB、1.3 萬檔，
                             # 一張 3～9 秒）；以前在主迴圈裡同步做，16 張單就得一張一張排、主迴圈每輪卡 11 秒。改丟背景後主迴圈不等檢出。
LOG_KEEP_S = 24 * 3600       # 測試單 log 至少留到所屬卡放行或撤回後這麼久（還沒放行就一直留，見 _job_resolved_at）


def job_log_deletable(finished_at, resolved_at, now: float, keep_s: float = LOG_KEEP_S) -> bool:
    """這份 log 現在可不可以清：卡的放行／撤回／合併／放棄時間（resolved_at）已知，
    且單結束與該時間都超過保留期才可以。resolved_at 不知道（None）一律保留——寧可多留不可清掉還要用的。"""
    if resolved_at is None:
        return False
    base = max(float(finished_at or 0), float(resolved_at))
    return float(now) - base >= float(keep_s)


class SpecError(Exception):
    pass


def parse_spec(text: Optional[str], cfg) -> Dict[str, Any]:
    if text is None:
        raise SpecError(f"尖端沒有 {SPEC_FILE}（或太大）")
    try:
        d = json.loads(text)
    except ValueError as e:
        raise SpecError(f"{SPEC_FILE} 不是合法 JSON：{e}")
    if not isinstance(d, dict):
        raise SpecError(f"{SPEC_FILE} 必須是物件")
    cmd = d.get("cmd")
    if isinstance(cmd, str):
        cmd = ["bash", "-c", cmd]
    if not (isinstance(cmd, list) and cmd and all(isinstance(x, str) for x in cmd)):
        raise SpecError("cmd 必填：字串（用 bash -c 跑）或字串陣列")
    out: Dict[str, Any] = {"cmd": cmd}
    for k, lo in (("cores", 1), ("est_s", 1)):
        v = d.get(k)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v < lo:
            raise SpecError(f"{k} 必填，數字 ≥ {lo}")
        out[k] = v
    out["cores"] = int(out["cores"])
    mx = d.get("max_s", out["est_s"] * 2)
    if isinstance(mx, bool) or not isinstance(mx, (int, float)) or mx < 1:
        raise SpecError("max_s 必須是數字")
    out["max_s"] = float(min(max(mx, out["est_s"]), cfg.lease_max_s))
    prio = d.get("prio", "normal")
    if prio not in L.PRIOS:
        raise SpecError(f"prio 只能是 {'／'.join(L.PRIOS)}")
    out["prio"] = prio
    commit = d.get("commit")
    if commit is not None and not (isinstance(commit, str) and re.fullmatch(r"[0-9a-fA-F]{7,40}", commit)):
        raise SpecError("commit 必須是提交 sha")
    out["commit"] = commit
    cap = d.get("capture", DEFAULT_CAPTURE)
    if not (isinstance(cap, list) and all(isinstance(x, str) and x for x in cap)):
        raise SpecError("capture 必須是字串陣列")
    out["capture"] = cap[:50]
    tail = d.get("tail", 80)
    out["tail"] = max(0, min(int(tail) if isinstance(tail, (int, float)) and not isinstance(tail, bool) else 80, MAX_TAIL))
    arts = d.get("artifacts", [])
    if not (isinstance(arts, list) and all(isinstance(x, str) for x in arts)):
        raise SpecError("artifacts 必須是字串陣列（相對路徑的 glob）")
    out["artifacts"] = arts[:20]
    env = d.get("env", {})
    if not (isinstance(env, dict) and all(isinstance(k, str) and isinstance(v, str) for k, v in env.items())):
        raise SpecError("env 必須是字串對字串")
    out["env"] = env
    whole = d.get("whole", False)
    if not isinstance(whole, bool):
        raise SpecError("whole 必須是 true 或 false")
    out["whole"] = whole
    out["note"] = str(d.get("note") or "")[:200]
    grp = d.get("group")
    if grp is not None:
        if not isinstance(grp, str) or not re.fullmatch(r"[A-Za-z0-9._/-]{1,64}", grp.strip()):
            raise SpecError("group 格式不對（英數字與 . _ / -，64 字內）")
        grp = grp.strip()
    out["group"] = grp or None
    return out


def _board(cfg, method: str, path: str, body=None, timeout: float = 20):
    import urllib.request
    tok = ""
    if cfg.jobs_token_file:
        with open(cfg.jobs_token_file, encoding="utf-8") as f:
            tok = f.read().strip()
    req = urllib.request.Request(cfg.jobs_url + path, method=method,
                                 data=None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8"),
                                 headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json",
                                          "User-Agent": "jet"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8") or "null")


class JobRunner:
    def __init__(self, sched):
        self.s = sched
        self.procs: Dict[int, subprocess.Popen] = {}
        self.ctx: Dict[int, Any] = {}
        self.logs: Dict[int, Any] = {}
        self._recovered = False
        self._last_poll = 0.0
        self.board = _board          # 測試可換
        self._inflight: Dict[int, threading.Thread] = {}      # 背景送出中的「開跑了」回報
        self._done: "queue.Queue" = queue.Queue()
        self.started_last_step = 0
        self._pool = ThreadPoolExecutor(max_workers=START_WORKERS, thread_name_prefix="jetjob-start")
        self._starting: Dict[int, Any] = {}                    # 背景建 worktree＋開行程中的單：id → Future
        self._cancel_since: Optional[int] = None              # 下次領單帶的 cancelled_since（看板時間，秒）
        self._accepted_recovered = False                      # 看板 accepted 重收完成沒：啟動先帶 include_accepted 翻完所有 accepted 才算
        self._last_log_clean = 0.0                             # 上次刷新 log 保護快照的時間（主行程算好、背景只讀）
        self._sha_branch: Dict[str, Optional[str]] = {}        # commit 雜湊 → 所屬分支（查不到是 None）；同一 sha 只查一次
        self._disk_wait_seen = set()                           # 已印過 JET_DISK_WAIT 的單：連續等碟只印第一次，開跑／結束時清

    @property
    def cfg(self):
        return self.s.cfg

    # ---------- 主迴圈 ----------
    def step(self) -> None:
        if not self.cfg.jobs_enabled:
            return
        con = self.s.con
        if not self._recovered:
            self._recover()
        if self.cfg.jobs_url:
            self._flush_reports()
            if time.time() - self._last_poll >= self.cfg.jobs_poll_s:
                self._last_poll = time.time()
                self._scan_board()
        else:
            self._scan()
        self._collect_reports()
        self.started_last_step = 0
        self._collect_starts()
        self._clean_logs_step()
        for r in list(con.execute("SELECT * FROM jetjobs WHERE status IN ('queued','running')")):
            try:
                if r["status"] == "queued":
                    if r["id"] in self._starting:          # 背景還在檢出：租約照樣心跳，別被當成沒人用收回
                        con.execute("UPDATE leases SET heartbeat_at=? WHERE id=? AND status='granted'",
                                    (self.s.clock(), r["lease_id"]))
                        continue
                    self._maybe_start(r)
                else:
                    self._poll(r)
            except Exception as e:
                log.exception("測試工作 %s 出錯", r["name"])
                self._finish(r, "infra", None, f"排隊器內部錯誤：{type(e).__name__}: {str(e)[:200]}")

    def _recover(self):
        """換版重啟：上一代開的工作（不是我們的子行程）殺掉、記成中斷，結果照寫，工作分支留著不刪就會再跑一次。"""
        self._recovered = True
        for r in list(self.s.con.execute("SELECT * FROM jetjobs WHERE status='running'")):
            if r["pgid"]:
                try:
                    os.killpg(r["pgid"], signal.SIGKILL)
                except OSError:
                    pass
            if r["workdir"]:
                try:
                    self.s.repo.adopt_worktree(r["workdir"]).__exit__(None, None, None)
                except Exception:
                    pass
            if r["lease_id"]:
                L._end(self.s.con, r["lease_id"], "released", self.s.clock(), "換版中斷")
            self.s.con.execute("UPDATE jetjobs SET status='interrupted', finished_at=? WHERE id=?", (self.s.clock(), r["id"]))
            if r["board_id"] and r["spec"]:                  # 看板的單不會再出現在排隊清單：自己重排一次
                spec = json.loads(r["spec"])
                why_low = self._disk_low_why()                 # 碟不夠先不租（租約那步的開頭先問碟）
                lease = None
                if why_low is None:
                    lease = L.request(self.s.con, self.s.clock(), {"owner": f"job:{r['board_id']}"[:64], "cores": spec["cores"],
                                                                "est_s": spec["est_s"], "max_s": spec["max_s"], "group": spec.get("group"),
                                                                "prio": spec["prio"], "note": spec.get("note", ""), "whole": 1 if spec.get("whole") else 0})
                self.s.con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id,board_id) "
                                   "VALUES(?,?,?,'queued',?,?,?,?)", (r["name"], r["sha"], r["target_sha"], self.s.clock(),
                                                                      r["spec"], (lease["id"] if lease else None), r["board_id"]))
                if why_low is not None:
                    self._note_disk_wait(r["board_id"], "no_lease", why_low)

    def _scan(self):
        con, repo = self.s.con, self.s.repo
        refs = repo.list_refs(self.cfg.jobs_pattern)
        for name, sha in refs.items():
            seen = con.execute("SELECT status FROM jetjobs WHERE name=? AND sha=? ORDER BY id DESC LIMIT 1",
                               (name, sha)).fetchone()
            if seen is not None and seen["status"] != "interrupted":
                continue
            if not NAME_RE.match(name):
                continue
            try:
                spec = parse_spec(repo.show_file(sha, SPEC_FILE), self.cfg)
                target = sha
                if spec["commit"]:
                    target = repo._out("rev-parse", "--verify", "-q", spec["commit"] + "^{commit}")
            except Exception as e:
                cur = con.execute("INSERT INTO jetjobs(name,sha,status,queued_at,spec) VALUES(?,?,'queued',?,?)",
                                  (name, sha, self.s.clock(), "{}"))
                row = con.execute("SELECT * FROM jetjobs WHERE id=?", (cur.lastrowid,)).fetchone()
                self._finish(row, "invalid", None, f"工作設定不對：{e}")
                continue
            why_low = self._disk_low_why()                     # 碟不夠先不租
            lease = None
            if why_low is None:
                lease = L.request(con, self.s.clock(), {"owner": f"jetjob:{name}"[:64], "cores": spec["cores"],
                                                     "est_s": spec["est_s"], "max_s": spec["max_s"], "group": spec.get("group"),
                                                     "prio": spec["prio"], "note": spec["note"],
                                                     "whole": 1 if spec.get("whole") else 0})
            cur = con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id) VALUES(?,?,?,'queued',?,?,?)",
                        (name, sha, target, self.s.clock(), json.dumps(spec, ensure_ascii=False), (lease["id"] if lease else None)))
            if why_low is not None:
                self._note_disk_wait(cur.lastrowid, "no_lease", why_low)
        # 工作分支被推新提交或被刪：還在排的舊版本取消
        for r in list(con.execute("SELECT * FROM jetjobs WHERE status='queued'")):
            if refs.get(r["name"]) != r["sha"]:
                self._clear_disk_wait(r)
                if r["lease_id"]:
                    L._end(con, r["lease_id"], "cancelled", self.s.clock(), "工作分支已更新或刪除")
                con.execute("UPDATE jetjobs SET status='superseded', finished_at=? WHERE id=?", (self.s.clock(), r["id"]))

    # ---------- 看板測試單 ----------
    def _scan_board(self):
        con, repo = self.s.con, self.s.repo
        try:
            jobs, cancelled = self._fetch_board_jobs()
        except Exception as e:
            log.warning("領測試單失敗：%s", str(e)[:200])
            return
        # 看板上最近取消的單：本地還在等核（accepted 之後才取消）就直接結束、不開跑；正在跑就殺掉（_stop_if_board_cancelled）
        for cid in cancelled:
            for r in list(con.execute("SELECT id FROM jetjobs WHERE board_id=? AND status IN ('queued','running')", (str(cid),))):
                self._stop_if_board_cancelled(r["id"])
        fetched: Dict[str, bool] = {}       # 同一輪同一分支只 fetch 一次（12-12 一次 16 張同分支，逐張 fetch 讓主迴圈卡 40 秒）
        taken = 0
        for j in jobs:
            bid = str(j.get("id") or "")
            if not bid or con.execute("SELECT 1 FROM jetjobs WHERE board_id=? AND status!='interrupted'", (bid,)).fetchone():
                continue
            recovering = str(j.get("status") or "") == "accepted"   # 看板已 accepted、本地沒有：啟動重收，不算進每輪上限（一輪收齊）
            if not recovering:
                if taken >= MAX_NEW_PER_SCAN:
                    self._last_poll = 0.0           # 還有沒收的：下一輪馬上再領，不等 jobs_poll_s
                    continue                        # 不 break：後面可能還有要重收的 accepted
                taken += 1
            branch, commit = j.get("branch"), j.get("commit")
            name = str(branch or commit or bid)[:100]           # 用 commit 送的單先以雜湊命名；驗證成功後（下方）改對到所屬分支
            try:
                spec = parse_spec(json.dumps(j.get("spec") or {}), self.cfg)
                if commit:
                    target = repo._out("rev-parse", "--verify", "-q", commit + "^{commit}")
                else:
                    if not (isinstance(branch, str) and NAME_RE.match(branch)):
                        raise SpecError("branch 格式不對")
                    if branch not in fetched:
                        repo._git("fetch", "-q", "--no-tags", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}", check=False)
                        fetched[branch] = True
                    target = repo._out("rev-parse", "--verify", "-q", f"refs/remotes/origin/{branch}")
                if not target:
                    raise SpecError(f"找不到 {branch or commit}")
                if commit and not branch:                      # 對到所屬分支存名（之後查卡狀態用分支名）；對不到就維持雜湊，保守保留
                    owner_branch = self._branch_for_sha(target)
                    if owner_branch:
                        name = owner_branch[:100]
            except Exception as e:
                cur = con.execute("INSERT INTO jetjobs(name,sha,status,queued_at,spec,board_id) VALUES(?,?,'queued',?,?,?)",
                                  (name, "", self.s.clock(), "{}", bid))
                self._finish(con.execute("SELECT * FROM jetjobs WHERE id=?", (cur.lastrowid,)).fetchone(),
                             "invalid", None, f"測試單不對：{e}")
                continue
            why_low = self._disk_low_why()                     # 碟不夠先不租：留 queued，下一輪再問（等核流程照舊）
            lease = None
            if why_low is None:
                lease = L.request(con, self.s.clock(), {"owner": f"job:{bid}"[:64], "cores": spec["cores"],
                                                     "est_s": spec["est_s"], "max_s": spec["max_s"], "group": spec.get("group"),
                                                     "prio": spec["prio"], "note": spec["note"],
                                                     "whole": 1 if spec.get("whole") else 0})
            cur = con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id,board_id) "
                              "VALUES(?,?,?,'queued',?,?,?,?)",
                              (name, target, target, self.s.clock(), json.dumps(spec, ensure_ascii=False), (lease["id"] if lease else None), bid))
            if why_low is not None:
                self._note_disk_wait(bid, "no_lease", why_low)
            # 單已進本地佇列（租約已 request 或因碟先不租）：背景回報 accepted，把看板領單窗讓出來（不擋主迴圈；送不出照 report 重送）。
            # 重收的單看板本來就是 accepted，不再送（省一筆寫入）。
            if not recovering:
                self._report_async(cur.lastrowid, {"id": bid, "status": "accepted"})

    def _fetch_board_jobs(self):
        """領單，回 (單, 最近取消的單號)。平常只領 queued；啟動後（_accepted_recovered 還沒成立）帶 include_accepted=1，照 next_accepted_after
        把看板上所有 accepted 翻完（每頁 50），一次收齊，翻完才算重收完成；中途失敗下一輪重翻。
        第一頁另帶 cancelled_since：看板回這之後取消的單號與看板時間 now，下一輪從 now 往前 CANCEL_OVERLAP_S 再問（不靠兩邊時鐘對齊）。"""
        since = self._cancel_since if self._cancel_since is not None else int(time.time()) - CANCEL_FIRST_LOOKBACK_S
        first = (QUEUE_JOBS_PATH + "?" if self._accepted_recovered else QUEUE_JOBS_ACCEPTED_PATH + "&") + f"cancelled_since={max(0, int(since))}"
        d = self.board(self.cfg, "GET", first) or {}
        cancelled = [str(x) for x in (d.get("cancelled") or [])]
        if isinstance(d.get("now"), (int, float)):
            self._cancel_since = int(d["now"]) - CANCEL_OVERLAP_S
        if self._accepted_recovered:
            return d.get("jobs") or [], cancelled
        out: Dict[str, dict] = {}
        cur = None
        for page in range(ACCEPTED_MAX_PAGES):
            if page:
                d = self.board(self.cfg, "GET", QUEUE_JOBS_ACCEPTED_PATH + "&accepted_after=" + urllib.parse.quote(str(cur))) or {}
            for j in d.get("jobs") or []:
                out.setdefault(str(j.get("id") or ""), j)
            cur = d.get("next_accepted_after")
            if not cur:                       # 翻到底（舊版看板沒有這欄也當到底）
                self._accepted_recovered = True
                break
        else:
            log.warning("看板 accepted 超過 %d 頁，這輪先收到這裡，下輪接著翻", ACCEPTED_MAX_PAGES)
        jobs = [j for k, j in out.items() if k]
        jobs.sort(key=lambda j: 0 if str(j.get("status") or "") == "accepted" else 1)   # 重收的先排（不受上限），其餘照看板順序
        return jobs, cancelled

    def _report(self, rid: int, body: Dict[str, Any]) -> Optional[dict]:
        """送一筆回報給看板；送不出去就存著，下一輪再送（只留最新一筆）。"""
        try:
            res = self.board(self.cfg, "POST", "/hooks/jobs", body)
            self.s.con.execute("UPDATE jetjobs SET report=NULL WHERE id=?", (rid,))
            return res
        except Exception as e:
            if self._drop_accepted_retry(rid, body, e, flushing=True):
                return None
            log.warning("回報測試單失敗（稍後重送）：%s", str(e)[:200])
            self.s.con.execute("UPDATE jetjobs SET report=? WHERE id=?", (json.dumps(body, ensure_ascii=False), rid))
            return None

    def _drop_accepted_retry(self, rid: int, body: Dict[str, Any], err: Exception, flushing: bool = False) -> bool:
        """accepted 回報送不出時要不要放棄重送（True＝放棄）。accepted 只是讓出領單窗，掉了最多是窗多佔一格，
        不能蓋掉更重要的回報：①看板回 4xx（舊版看板不認得 accepted）不重送，否則 5 格重送名額會被卡住；
        ②本地已不在 queued（開跑或結束了），或已存著別的回報（例如 running 送失敗），不蓋掉它。"""
        if str(body.get("status") or "") != "accepted":
            return False
        con = self.s.con
        if isinstance(err, urllib.error.HTTPError) and 400 <= err.code < 500:
            log.warning("看板不收 accepted 回報（HTTP %s，看板可能是舊版），不重送", err.code)
            if flushing:
                con.execute("UPDATE jetjobs SET report=NULL WHERE id=?", (rid,))
            return True
        row = con.execute("SELECT status, report FROM jetjobs WHERE id=?", (rid,)).fetchone()
        if row is None or row["status"] != "queued":
            if flushing:
                con.execute("UPDATE jetjobs SET report=NULL WHERE id=?", (rid,))
            return True
        if not flushing and row["report"]:
            try:
                if str(json.loads(row["report"]).get("status") or "") != "accepted":
                    return True
            except ValueError:
                pass
        return False

    def _report_async(self, rid: int, body: Dict[str, Any]) -> None:
        """「開跑了」回報丟背景送，不擋主迴圈；結果下一輪 _collect_reports 收（背景執行緒不碰資料庫）。"""
        def run():
            try:
                self._done.put((rid, body, self.board(self.cfg, "POST", "/hooks/jobs", body), None))
            except Exception as e:
                self._done.put((rid, body, None, e))
        t = threading.Thread(target=run, name=f"jetjob-report-{rid}", daemon=True)
        self._inflight[rid] = t
        t.start()

    def _collect_reports(self) -> None:
        con = self.s.con
        while True:
            try:
                rid, body, res, err = self._done.get_nowait()
            except queue.Empty:
                return
            self._inflight.pop(rid, None)
            if err is not None:
                if self._drop_accepted_retry(rid, body, err):
                    continue
                log.warning("回報測試單失敗（稍後重送）：%s", str(err)[:200])
                con.execute("UPDATE jetjobs SET report=? WHERE id=?", (json.dumps(body, ensure_ascii=False), rid))
                continue
            con.execute("UPDATE jetjobs SET report=NULL WHERE id=?", (rid,))
            if res and res.get("status") == "cancelled":           # 送單的人取消了
                self._stop_if_board_cancelled(rid)

    def _stop_if_board_cancelled(self, rid: int) -> None:
        """看板回報回 cancelled：還沒開跑（queued，accepted 回報時最常遇到）直接結束本地列、不開跑；
        正在跑就殺掉收尾；已結束的列不動。"""
        row = self.s.con.execute("SELECT * FROM jetjobs WHERE id=?", (rid,)).fetchone()
        if row is None:
            return
        if row["status"] == "queued":
            self._finish(row, "cancelled", None, "送單的人取消")
            return
        proc = self.procs.get(rid)
        if row["status"] != "running" or proc is None:
            return
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        proc.wait()
        self._finish(row, "cancelled", None, "送單的人取消")

    def _flush_reports(self):
        for r in list(self.s.con.execute("SELECT id, report FROM jetjobs WHERE report IS NOT NULL LIMIT 5")):
            res = self._report(r["id"], json.loads(r["report"]))
            if res and res.get("status") == "cancelled":           # 重送的回報被看板回已取消
                self._stop_if_board_cancelled(r["id"])

    # ---------- log 保留保護（到所屬卡放行／撤回後 24 小時；本卡不新增刪除路徑） ----------
    def _clean_logs_step(self) -> None:
        """節流地把「還不能清的 log」快照放到 DiskGuard.extra_protected_paths。

        只做保留／保護：jetjobs 程式不刪任何 log（刪除仍走磁碟清理照舊，只是保護期之內的
        log 進保護清單不會被碰）。快照在主行程算好（要查資料庫）；磁碟清理的背景執行緒只讀這份清單，不碰資料庫。"""
        now = self.s.clock()
        interval = max(int(getattr(self.cfg, "jobs_poll_s", 30) or 0), 30)
        if now - self._last_log_clean < interval:
            return
        self._last_log_clean = now
        try:
            prot = self._protected_log_paths(now=now)
        except Exception:
            log.exception("計算測試單 log 保護清單出錯")
            prot = None
        disk = getattr(self.s, "disk", None)
        if disk is not None and prot is not None:
            disk.extra_protected_paths = prot

    def _branch_for_sha(self, sha: str) -> Optional[str]:
        """這個 commit 的所屬分支：先查 branches 表的 head、正規遠端分支含此 commit 的。
        查不到回 None（例如孤立 commit）——呼叫端一律當「不知道」保守保留，絕不拿來起算刪除時間。"""
        if not sha:
            return None
        if sha in self._sha_branch:
            return self._sha_branch[sha]
        out: Optional[str] = None
        try:
            row = self.s.con.execute(
                "SELECT name FROM branches WHERE head_sha=? ORDER BY updated_at DESC LIMIT 1",
                (sha,)).fetchone()
            if row is not None:
                out = row[0]
            else:
                listing = self.s.repo._out("branch", "-r", "--contains", sha, check=False)
                cands = []
                for line in listing.splitlines():
                    b = line.strip().lstrip("* ").strip()
                    if b.startswith("origin/"):
                        b = b[len("origin/"):]
                    if b and b not in ("HEAD", "main"):
                        cands.append(b)
                entries = getattr(self.s, "_entries", None) or {}
                out = next((b for b in cands if b in entries), cands[0] if cands else None)
        except Exception as e:
            log.warning("查 commit 所屬分支失敗（保守保留）：%s", str(e)[:200])
            out = None
        self._sha_branch[sha] = out
        return out

    def _job_branch(self, r) -> Optional[str]:
        """這張單所屬的分支名。用 commit 送的單 name 是雜湊：對到 branches 表或含該 commit 的分支才算數；
        對不到回 None（查不到就保留）。name 本身是分支名時直接用。"""
        name = r["name"]
        con = self.s.con
        entries = getattr(self.s, "_entries", None)
        if entries is not None and name in entries:
            return name
        if con.execute("SELECT 1 FROM branches WHERE name=?", (name,)).fetchone():
            return name
        if (entries is None and NAME_RE.match(str(name or ""))
                and not re.fullmatch(r"[0-9a-fA-F]{7,40}", str(name))):
            return name                                      # 來源還沒拉過：先當分支名走保守路徑（查不到狀態就保留）
        for sha in (r["sha"], r["target_sha"]):
            found = self._branch_for_sha(str(sha or ""))
            if found:
                return found
        return name if NAME_RE.match(str(name or "")) and not re.fullmatch(r"[0-9a-fA-F]{7,40}", str(name)) else None

    def _first_seen(self, key: str, now: float) -> float:
        """第一次看到某狀態的時間，存在 meta（重啟不忘）。之後清理以此為準、再加保留期，偏保守。"""
        v = store.get_meta(self.s.con, key)
        if v is None:
            store.set_meta(self.s.con, key, repr(float(now)))
            return float(now)
        try:
            return float(v)
        except (TypeError, ValueError):
            return float(now)

    def _job_resolved_at(self, r, now: float) -> Optional[float]:
        """這張單所屬卡的「放行／撤回／合併／放棄」時間；還沒放行、或查不到，一律回 None（保留）。

        卡的狀態來源（既有資料，不新增看板欄位）：
        - 看板單的分支名就是它所屬分支；清單 entries 依分支名給（有 approved_sha＝已放行、沒有＝未放行，含送審中）。
        - 放行與撤回時間取 approvals 表（排隊器套用清單時寫的 at／revoked_at）。
        - 已合併取 branches.state／updated_at；放棄取來源 drops 的 dropping_at。
        - 清單上查不到時間戳的已處理分支，用「第一次看到不在清單上」的時間（meta 記著），不會立刻刪。
        非看板的工作分支單沒有所屬卡：以單的結束時間為準。
        """
        if not r["board_id"]:
            return r["finished_at"]
        branch = self._job_branch(r)
        if branch is None:
            return None                                      # 對不到所屬分支／卡（孤立 commit 單）：不知道就保留，絕不起算 24 小時刪
        con = self.s.con
        active_at = revoked_at = None
        for a in con.execute("SELECT at, revoked_at FROM approvals WHERE branch=?", (branch,)):
            if a["revoked_at"] is None:
                active_at = a["at"] if active_at is None else max(active_at, a["at"])
            else:
                revoked_at = a["revoked_at"] if revoked_at is None else max(revoked_at, a["revoked_at"])
        brow = con.execute("SELECT * FROM branches WHERE name=?", (branch,)).fetchone()
        entries = getattr(self.s, "_entries", None)
        if entries is not None:
            e = entries.get(branch)
            if e is not None:
                con.execute("DELETE FROM meta WHERE key=?", (f"joblog_absent:{branch}",))   # 分支在清單上：清掉離開清單時記的 absent 起算，之後再離開重新起算
                if e.get("approved_sha"):
                    return active_at if active_at is not None else self._first_seen(f"joblog_approved:{branch}", now)
                if revoked_at is not None:      # 曾放行又撤回：至少留到撤回後保留期（之後才清）
                    return revoked_at
                return None                      # 還沒放行（含送審中）：一直保留
            cands = [x for x in (revoked_at,) if x is not None]
            if brow is not None and brow["state"] == "merged":
                cands += [x for x in (brow["updated_at"], active_at) if x is not None]
            for d in (getattr(getattr(self.s, "source", None), "drops", None) or []):
                if isinstance(d, dict) and d.get("branch") == branch and d.get("dropping_at") is not None:
                    cands.append(float(d["dropping_at"]))
            if cands:
                return max(cands)
            if brow is not None:
                return self._first_seen(f"joblog_absent:{branch}", now)   # jet 看過這條分支只是不在清單：第一次看到起算
            return None                                      # 連 branches 表都沒有這條分支：不知道就保留，不起算
        if brow is None:
            return None                          # 來源還沒拉成功過、也查不到分支：不知道就保留
        if brow["state"] == "merged":
            vals = [x for x in (brow["updated_at"], active_at, revoked_at) if x is not None]
            return max(vals) if vals else None
        if brow["content_id"]:
            m = con.execute("SELECT MAX(at) FROM approvals WHERE branch=? AND content_id=? AND revoked_at IS NULL",
                            (branch, brow["content_id"])).fetchone()
            if m is not None and m[0] is not None:
                return float(m[0])
        if revoked_at is not None:
            return revoked_at
        return None

    def _protected_log_paths(self, now: Optional[float] = None) -> List[str]:
        """還不能清的 log 路徑（給磁碟清理的保護快照用）：還在跑的、未放行、查不到狀態的一律保護；
        只有所屬卡放行／撤回／合併／放棄且單結束都超過保留期 24 小時才離開清單（離開清單後由磁碟清理照舊處理，本程式不刪）。"""
        now = self.s.clock() if now is None else float(now)
        out: List[str] = []
        for r in self.s.con.execute(
                "SELECT * FROM jetjobs WHERE log_path IS NOT NULL AND log_path!='' ORDER BY id"):
            if not r["log_path"] or not os.path.isfile(r["log_path"]):
                continue
            if r["status"] in ("queued", "running") or r["id"] in self.logs:
                out.append(r["log_path"])
                continue
            if not job_log_deletable(r["finished_at"], self._job_resolved_at(r, now), now):
                out.append(r["log_path"])
        return out

    def _disk_low_why(self) -> Optional[str]:
        """碟不夠回原因（照 scheduler 自家派工在租核前先問碟），夠回 None。"""
        disk = getattr(self.s, "disk", None)
        if disk is not None and disk.enabled:
            return disk.why_low(self.cfg.state_dir)
        return None

    def _disk_wait_seen_set(self):
        seen = getattr(self, "_disk_wait_seen", None)
        if seen is None:
            seen = self._disk_wait_seen = set()
        return seen

    def _note_disk_wait(self, job_key, act: str, why: str) -> None:
        """因碟不租／放掉租約印一行；同一單連續等碟只印第一次（開跑或結束時清，見 _clear_disk_wait）。"""
        seen = self._disk_wait_seen_set()
        key = str(job_key)
        if key in seen:
            return
        seen.add(key)
        log.info("JET_DISK_WAIT job=%s act=%s why=%s", job_key, act, why)

    def _clear_disk_wait(self, r) -> None:
        self._disk_wait_seen_set().discard(str(r["board_id"] or r["id"]))

    def _maybe_start(self, r):
        """租約拿到核了就把「建 worktree＋開行程」丟背景；主迴圈不等，下一輪 _collect_starts 收結果寫資料庫。
        還沒租約（建立時碟不夠、或租到後因碟放掉）先問碟：不夠不建租約留排隊，夠了才建（下一輪授予）。"""
        con = self.s.con
        if not r["lease_id"]:
            why = self._disk_low_why()
            if why:
                self._note_disk_wait(r["board_id"] or r["id"], "no_lease", why)
                return
            spec = json.loads(r["spec"] or "{}")
            owner = f"job:{r['board_id']}" if r["board_id"] else f"jetjob:{r['name']}"
            lease = L.request(con, self.s.clock(), {"owner": owner[:64], "cores": spec["cores"],
                                                     "est_s": spec["est_s"], "max_s": spec["max_s"], "group": spec.get("group"),
                                                     "prio": spec["prio"], "note": spec.get("note", ""),
                                                     "whole": 1 if spec.get("whole") else 0})
            con.execute("UPDATE jetjobs SET lease_id=? WHERE id=? AND status='queued'", (lease["id"], r["id"]))
            return
        lease = con.execute("SELECT * FROM leases WHERE id=?", (r["lease_id"],)).fetchone()
        if lease is None or lease["status"] in ("cancelled", "expired", "lost", "released"):
            self._finish(r, "infra", None, f"租約沒拿到核：{lease['end_reason'] if lease else '不見了'}")
            return
        if lease["status"] != "granted":
            return
        why = self._disk_low_why()
        if why:
            # 超額：不准拿著租約續心跳空等（deadline 照算，最後會被判 infra）。放掉租約回排隊清 lease_id，
            # 不算 infra、不算失敗次數；下一輪重新走上面的「先問碟才建租約」。
            L._end(con, r["lease_id"], "released", self.s.clock(), "disk_wait")
            con.execute("UPDATE jetjobs SET lease_id=NULL WHERE id=?", (r["id"],))
            self._note_disk_wait(r["board_id"] or r["id"], "release", why)
            return
        self._clear_disk_wait(r)
        spec = json.loads(r["spec"])
        cores = [int(x) for x in lease["cores"].split(",")]
        d = os.path.join(self.cfg.state_dir, "jetjobs", str(r["id"]))
        env = dict(os.environ)
        env.update(dict(self.cfg.job_env))
        env.update(spec["env"])
        env.update({"JET_CORES": ",".join(map(str, cores)), "JET_NCORES": str(len(cores)),
                    "JET_JOB": r["name"], "JET_JOB_ID": str(r["id"])})
        self._starting[r["id"]] = self._pool.submit(self._prepare, r["target_sha"], spec["cmd"], env, set(cores), d)

    def _prepare(self, sha, cmd, env, cs, d):
        """背景執行緒：不碰資料庫。回傳 (ctx, wd, proc, lf, log_p, 錯誤)。"""
        ctx = self.s.repo.worktree(sha)
        wd = ctx.__enter__()
        os.makedirs(d, exist_ok=True)
        log_p = os.path.join(d, "output.log")
        lf = open(log_p, "wb")
        try:
            proc = subprocess.Popen(cmd, cwd=wd, env=env, stdout=lf, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL, start_new_session=True,
                                    preexec_fn=lambda: os.sched_setaffinity(0, cs))
        except Exception as e:
            lf.close()
            ctx.__exit__(None, None, None)
            return None, None, None, None, None, e
        return ctx, wd, proc, lf, log_p, None

    def _collect_starts(self) -> None:
        con = self.s.con
        for rid, fut in list(self._starting.items()):
            if not fut.done():
                continue
            del self._starting[rid]
            r = con.execute("SELECT * FROM jetjobs WHERE id=?", (rid,)).fetchone()
            try:
                ctx, wd, proc, lf, log_p, err = fut.result()
            except Exception as e:                       # 建 worktree 失敗
                if r is not None:
                    self._finish(r, "infra", None, f"排隊器內部錯誤：{type(e).__name__}: {str(e)[:200]}")
                continue
            if r is None:
                continue
            if err is not None:
                self._finish(r, "infra", None, f"指令開不起來：{err}")
                continue
            lease = con.execute("SELECT * FROM leases WHERE id=?", (r["lease_id"],)).fetchone()
            if r["status"] != "queued" or lease is None or lease["status"] != "granted":   # 檢出中被取消／收回
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except OSError:
                    pass
                proc.wait()
                lf.close()
                ctx.__exit__(None, None, None)
                if r["status"] == "queued":
                    self._finish(r, "infra", None, f"租約沒拿到核：{lease['end_reason'] if lease else '不見了'}")
                continue
            self.procs[rid], self.ctx[rid], self.logs[rid] = proc, ctx, lf
            now = self.s.clock()
            con.execute("UPDATE leases SET pgid=?, heartbeat_at=? WHERE id=?", (proc.pid, now, r["lease_id"]))
            con.execute("UPDATE jetjobs SET status='running', started_at=?, pgid=?, workdir=?, log_path=?, cores=? WHERE id=?",
                        (now, proc.pid, wd, log_p, lease["cores"], rid))
            self.started_last_step += 1
            if r["board_id"]:
                self._report_async(rid, {"id": r["board_id"], "status": "running", "ran_sha": r["target_sha"]})

    def _poll(self, r):
        con = self.s.con
        proc = self.procs.get(r["id"])
        if proc is None:
            self._finish(r, "interrupted", None, "排隊器沒有這個行程（換版？）")
            return
        con.execute("UPDATE leases SET heartbeat_at=? WHERE id=? AND status='granted'", (self.s.clock(), r["lease_id"]))
        if r["id"] in self._inflight:          # 「開跑了」還沒送到看板，先別收尾（看板要先收到開跑才收結果）
            return
        rc = proc.poll()
        if rc is None:
            return
        lease = con.execute("SELECT status, deadline FROM leases WHERE id=?", (r["lease_id"],)).fetchone()
        timed_out = lease is not None and (lease["status"] == "expired" or
                                           (lease["deadline"] is not None and self.s.clock() >= lease["deadline"]))
        if timed_out:
            self._finish(r, "timeout", rc, "超過最長時間被收回")
            return
        if rc == 0:
            self._finish(r, "pass", rc, None)
            return
        # 環境無效：結束碼 3 且 log 有行首 VERDICT ENV_INVALID 才判 invalid（缺任一條件照舊 fail）；不自動重跑
        if rc == 3:
            lf = self.logs.get(r["id"])
            if lf:
                try:
                    lf.flush()
                except Exception:
                    pass
            env_line = _env_invalid_line(r["log_path"])
            if env_line:
                self._finish(r, "invalid", rc, f"環境無效（ENV_INVALID）：{env_line}")
                return
        self._finish(r, "fail", rc, None)

    # ---------- 收尾 ----------
    def _finish(self, r, status: str, rc: Optional[int], why: Optional[str]) -> None:
        con, now = self.s.con, self.s.clock()
        self._clear_disk_wait(r)
        rid = r["id"]
        lf = self.logs.pop(rid, None)
        if lf:
            lf.close()
        self.procs.pop(rid, None)
        spec = json.loads(r["spec"] or "{}")
        log_p = r["log_path"]
        files: Dict[str, bytes] = {}
        tail, caps = [], []
        if log_p and os.path.isfile(log_p):
            tail, caps = _scan_log(log_p, spec.get("tail", 80), spec.get("capture", DEFAULT_CAPTURE))
        ctx = self.ctx.pop(rid, None)
        wd = r["workdir"]
        if wd and ctx is not None:
            files.update(_artifacts(wd, spec.get("artifacts", []), self.cfg.jobs_max_artifact_kb))
            self._pool.submit(_quiet_exit, ctx)          # 刪 worktree 也丟背景（一個約 1 秒，一批單同時跑完會卡主迴圈）
        if r["lease_id"]:
            L._end(con, r["lease_id"], "released", now, "工作結束")
        started = r["started_at"]
        res = {"name": r["name"], "sha": r["sha"], "target_sha": r["target_sha"], "status": status, "exit_code": rc,
               "reason": why, "cores": r["cores"], "queued_at": r["queued_at"], "started_at": started, "finished_at": now,
               "seconds": round(now - started, 1) if started else None, "captured": caps, "tail": tail,
               "artifacts": sorted(files), "cmd": spec.get("cmd"), "log_on_host": log_p}
        if r["board_id"]:
            if status not in ("cancelled", "interrupted"):
                res["artifacts"] = {k[len("artifacts/"):]: _text_or_b64(v) for k, v in files.items()}
                res.pop("name", None)
                self._report(rid, {"id": r["board_id"], "status": status, "ran_sha": r["target_sha"], "result": res})
            con.execute("UPDATE jetjobs SET status=?, exit_code=?, finished_at=?, reason=? WHERE id=?",
                        (status, rc, now, why, rid))
            return
        base = f"{self.cfg.jobs_results_prefix}{r['name']}/{r['sha'][:12]}"
        out = {f"{base}/{k}": v for k, v in files.items()}
        body = json.dumps(res, ensure_ascii=False, indent=2).encode("utf-8")
        out[f"{base}/result.json"] = body
        out[f"{base}/log_tail.txt"] = "\n".join(tail).encode("utf-8")
        out[f"{self.cfg.jobs_results_prefix}{r['name']}/latest.json"] = body
        pushed = None
        try:
            pushed = self.s.repo.write_files(self.cfg.jobs_results_branch, out,
                                             f"jetjob {r['name']} {r['sha'][:12]}：{status}")
        except Exception as e:
            log.warning("寫測試工作結果失敗：%r", e)
        con.execute("UPDATE jetjobs SET status=?, exit_code=?, finished_at=?, result_sha=?, reason=? WHERE id=?",
                    (status, rc, now, pushed, why, rid))
        if pushed and status != "interrupted":
            try:
                self.s.repo.delete_branch(r["name"], r["sha"])      # 有新提交就不刪（會再跑新的）
            except Exception as e:
                log.info("工作分支 %s 沒刪：%s", r["name"], e)

    def shutdown(self):
        self._pool.shutdown(wait=True)
        self._collect_starts()                    # 剛開起來還沒登記的行程也要殺
        for rid, p in list(self.procs.items()):
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except OSError:
                pass


def _env_invalid_line(path: Optional[str]) -> Optional[str]:
    """log 裡行首 `VERDICT ENV_INVALID` 的那一行（沒有回 None）。只認行首，避免內文提到字面就誤判。"""
    if not path or not os.path.isfile(path):
        return None
    try:
        with open(path, "rb") as f:
            for raw in f:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line.startswith("VERDICT ENV_INVALID"):
                    return line
    except OSError:
        return None
    return None


def _quiet_exit(ctx) -> None:
    try:
        ctx.__exit__(None, None, None)
    except Exception:
        pass


def _text_or_b64(data: bytes) -> Dict[str, str]:
    try:
        return {"text": data.decode("utf-8")}
    except UnicodeDecodeError:
        import base64
        return {"base64": base64.b64encode(data).decode("ascii")}


def _scan_log(path: str, tail_n: int, capture: List[str]):
    from collections import deque
    tail: "deque[str]" = deque(maxlen=max(tail_n, 0) or 1)
    caps: List[str] = []
    with open(path, "rb") as f:
        for raw in f:
            line = raw.decode("utf-8", "replace").rstrip("\n")[:2000]
            if tail_n:
                tail.append(line)
            if len(caps) < MAX_CAPTURE_LINES and any(c in line for c in capture):
                caps.append(line)
    return (list(tail) if tail_n else []), caps


def _artifacts(wd: str, pats: List[str], max_kb: int) -> Dict[str, bytes]:
    out: Dict[str, bytes] = {}
    root = os.path.realpath(wd)
    total = 0
    for pat in pats:
        if os.path.isabs(pat) or ".." in pat.split("/"):
            continue
        for p in sorted(glob.glob(os.path.join(wd, pat), recursive=True))[:50]:
            real = os.path.realpath(p)
            if not real.startswith(root + os.sep) or not os.path.isfile(real):
                continue
            size = os.path.getsize(real)
            if size > max_kb * 1024 or total + size > max_kb * 1024 * 4:
                continue
            rel = os.path.relpath(real, root)
            with open(real, "rb") as f:
                out["artifacts/" + rel] = f.read()
            total += size
    return out
