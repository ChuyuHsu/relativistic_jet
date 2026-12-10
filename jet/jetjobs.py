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
import subprocess
import time
from typing import Any, Dict, List, Optional

from . import leases as L

log = logging.getLogger("jet")

SPEC_FILE = "job.json"
DEFAULT_CAPTURE = ["RESULT", "VERDICT", "FAIL", "SCRIPT ERROR", "PRESSURE_STAT"]
MAX_CAPTURE_LINES = 400
MAX_TAIL = 400
NAME_RE = re.compile(r"^[A-Za-z0-9._/-]{1,100}$")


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
    out["note"] = str(d.get("note") or "")[:200]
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
        self.adopted: Dict[int, int] = {}
        self.cancelling: set = set()            # 送單的人在開跑後取消、正在停的工作       # 換版後接回、不是我們子行程的工作：jetjobs id → pgid
        self._recovered = False
        self._last_poll = 0.0
        self.board = _board          # 測試可換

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
                self._check_cancelled()
        else:
            self._scan()
        for r in list(con.execute("SELECT * FROM jetjobs WHERE status IN ('queued','running')")):
            try:
                if r["status"] == "queued":
                    self._maybe_start(r)
                else:
                    self._poll(r)
            except Exception as e:
                log.exception("測試工作 %s 出錯", r["name"])
                self._finish(r, "infra", None, f"排隊器內部錯誤：{type(e).__name__}: {str(e)[:200]}")

    def _recover(self):
        """換版重啟：上一代開的工作，行程號與啟動時間對得上就接回來繼續管（結束碼從結束碼檔讀）；
        對不上（已結束很久、行程號被重用、重開機過）就記 infra、放核，看板的單自己重排一次。"""
        self._recovered = True
        con = self.s.con
        for r in list(con.execute("SELECT * FROM jetjobs WHERE status='running'")):
            lease = con.execute("SELECT * FROM leases WHERE id=?", (r["lease_id"],)).fetchone() if r["lease_id"] else None
            idn = L.ident(r["pgid"], lease["pgid_tag"]) if (r["pgid"] and lease is not None) else "unknown"
            if idn == "same" and lease["status"] == "granted" and r["workdir"]:
                try:
                    self.ctx[r["id"]] = self.s.repo.adopt_worktree(r["workdir"])
                except Exception:
                    pass
                self.adopted[r["id"]] = r["pgid"]
                log.info("換版接回測試工作 %s（pgid %s）", r["name"], r["pgid"])
                continue
            if idn == "same":
                L._kill_group(r["pgid"], signal.SIGKILL)
            if r["workdir"]:
                try:
                    self.s.repo.adopt_worktree(r["workdir"]).__exit__(None, None, None)
                except Exception:
                    pass
            if r["lease_id"]:
                L._end(con, r["lease_id"], "released", self.s.clock(), "換版中斷")
            con.execute("UPDATE jetjobs SET status='interrupted', finished_at=?, reason=? WHERE id=?",
                        (self.s.clock(), "換版後行程對不上（已結束或行程號被重用），記 infra 重排", r["id"]))
            if r["board_id"] and r["spec"]:                  # 看板的單不會再出現在排隊清單：自己重排一次
                spec = json.loads(r["spec"])
                lease = L.request(con, self.s.clock(), {"owner": f"job:{r['board_id']}"[:64], "cores": spec["cores"],
                                                         "est_s": spec["est_s"], "max_s": spec["max_s"],
                                                         "prio": spec["prio"], "note": spec.get("note", "")})
                con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id,board_id) "
                            "VALUES(?,?,?,'queued',?,?,?,?)", (r["name"], r["sha"], r["target_sha"], self.s.clock(),
                                                               r["spec"], lease["id"], r["board_id"]))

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
            lease = L.request(con, self.s.clock(), {"owner": f"jetjob:{name}"[:64], "cores": spec["cores"],
                                                     "est_s": spec["est_s"], "max_s": spec["max_s"],
                                                     "prio": spec["prio"], "note": spec["note"]})
            con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id) VALUES(?,?,?,'queued',?,?,?)",
                        (name, sha, target, self.s.clock(), json.dumps(spec, ensure_ascii=False), lease["id"]))
        # 工作分支被推新提交或被刪：還在排的舊版本取消
        for r in list(con.execute("SELECT * FROM jetjobs WHERE status='queued'")):
            if refs.get(r["name"]) != r["sha"]:
                if r["lease_id"]:
                    L._end(con, r["lease_id"], "cancelled", self.s.clock(), "工作分支已更新或刪除")
                con.execute("UPDATE jetjobs SET status='superseded', finished_at=? WHERE id=?", (self.s.clock(), r["id"]))

    # ---------- 看板測試單 ----------
    def _scan_board(self):
        con, repo = self.s.con, self.s.repo
        try:
            jobs = (self.board(self.cfg, "GET", "/api/queue/jobs") or {}).get("jobs") or []
        except Exception as e:
            log.warning("領測試單失敗：%s", str(e)[:200])
            return
        for j in jobs:
            bid = str(j.get("id") or "")
            if not bid or con.execute("SELECT 1 FROM jetjobs WHERE board_id=? AND status!='interrupted'", (bid,)).fetchone():
                continue
            branch, commit = j.get("branch"), j.get("commit")
            name = str(branch or commit or bid)[:100]
            try:
                spec = parse_spec(json.dumps(j.get("spec") or {}), self.cfg)
                if commit:
                    target = repo._out("rev-parse", "--verify", "-q", commit + "^{commit}")
                else:
                    if not (isinstance(branch, str) and NAME_RE.match(branch)):
                        raise SpecError("branch 格式不對")
                    repo._git("fetch", "-q", "--no-tags", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}", check=False)
                    target = repo._out("rev-parse", "--verify", "-q", f"refs/remotes/origin/{branch}")
                if not target:
                    raise SpecError(f"找不到 {branch or commit}")
            except Exception as e:
                cur = con.execute("INSERT INTO jetjobs(name,sha,status,queued_at,spec,board_id) VALUES(?,?,'queued',?,?,?)",
                                  (name, "", self.s.clock(), "{}", bid))
                self._finish(con.execute("SELECT * FROM jetjobs WHERE id=?", (cur.lastrowid,)).fetchone(),
                             "invalid", None, f"測試單不對：{e}")
                continue
            lease = L.request(con, self.s.clock(), {"owner": f"job:{bid}"[:64], "cores": spec["cores"],
                                                     "est_s": spec["est_s"], "max_s": spec["max_s"],
                                                     "prio": spec["prio"], "note": spec["note"]})
            con.execute("INSERT INTO jetjobs(name,sha,target_sha,status,queued_at,spec,lease_id,board_id) "
                        "VALUES(?,?,?,'queued',?,?,?,?)",
                        (name, target, target, self.s.clock(), json.dumps(spec, ensure_ascii=False), lease["id"], bid))

    def _check_cancelled(self):
        """看板上已取消的單：還在排隊的直接拿掉（不發核），已開跑的走租約收回那套停掉。"""
        con = self.s.con
        for r in list(con.execute("SELECT * FROM jetjobs WHERE board_id IS NOT NULL AND status IN ('queued','running')")):
            if r["id"] in self.cancelling:
                continue
            try:
                st = (self.board(self.cfg, "GET", f"/api/jobs/{r['board_id']}") or {}).get("status")
            except Exception:
                continue                                     # 讀不到就當沒取消，下一輪再看
            if st != "cancelled":
                continue
            if r["status"] == "queued":
                if r["lease_id"]:
                    L._end(con, r["lease_id"], "cancelled", self.s.clock(), "送單的人取消")
                self._finish(r, "cancelled", None, "送單的人取消（開跑前）")
            else:
                self.cancelling.add(r["id"])
                if r["lease_id"]:
                    L.begin_reap(con, r["lease_id"], "released", "送單的人取消")

    def _report(self, rid: int, body: Dict[str, Any]) -> Optional[dict]:
        """送一筆回報給看板；送不出去就存著，下一輪再送（只留最新一筆）。"""
        try:
            res = self.board(self.cfg, "POST", "/hooks/jobs", body)
            self.s.con.execute("UPDATE jetjobs SET report=NULL WHERE id=?", (rid,))
            return res
        except Exception as e:
            log.warning("回報測試單失敗（稍後重送）：%s", str(e)[:200])
            self.s.con.execute("UPDATE jetjobs SET report=? WHERE id=?", (json.dumps(body, ensure_ascii=False), rid))
            return None

    def _flush_reports(self):
        for r in list(self.s.con.execute("SELECT id, report FROM jetjobs WHERE report IS NOT NULL LIMIT 5")):
            self._report(r["id"], json.loads(r["report"]))

    def _maybe_start(self, r):
        con = self.s.con
        lease = con.execute("SELECT * FROM leases WHERE id=?", (r["lease_id"],)).fetchone()
        if lease is None or lease["status"] in ("cancelled", "expired", "lost", "released"):
            self._finish(r, "infra", None, f"租約沒拿到核：{lease['end_reason'] if lease else '不見了'}")
            return
        if lease["status"] != "granted":
            return
        spec = json.loads(r["spec"])
        cores = [int(x) for x in lease["cores"].split(",")]
        ctx = self.s.repo.worktree(r["target_sha"])
        wd = ctx.__enter__()
        d = os.path.join(self.cfg.state_dir, "jetjobs", str(r["id"]))
        os.makedirs(d, exist_ok=True)
        log_p = os.path.join(d, "output.log")
        lf = open(log_p, "wb")
        env = dict(os.environ)
        env.update(dict(self.cfg.job_env))
        env.update(spec["env"])
        rc_p = os.path.join(d, "rc")
        if os.path.exists(rc_p):
            os.remove(rc_p)
        env.update({"JET_CORES": ",".join(map(str, cores)), "JET_NCORES": str(len(cores)),
                    "JET_JOB": r["name"], "JET_JOB_ID": str(r["id"]), L.MARK: L.mark_of(con, r["lease_id"]),
                    "JET_RC_FILE": rc_p})
        cs = set(cores)
        # 外面包一層 bash 把結束碼寫進檔案：排隊器換版後接回（不是我們的子行程）也讀得到結束碼
        wrapped = ["bash", "-c", '"$@"; rc=$?; echo $rc > "$JET_RC_FILE"; exit $rc', "jetjob"] + list(spec["cmd"])
        try:
            proc = subprocess.Popen(wrapped, cwd=wd, env=env, stdout=lf, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL, start_new_session=True,
                                    preexec_fn=lambda: os.sched_setaffinity(0, cs))
        except Exception as e:
            lf.close()
            ctx.__exit__(None, None, None)
            self._finish(r, "infra", None, f"指令開不起來：{e}")
            return
        self.procs[r["id"]], self.ctx[r["id"]], self.logs[r["id"]] = proc, ctx, lf
        now = self.s.clock()
        con.execute("UPDATE leases SET pgid=?, pgid_tag=?, heartbeat_at=? WHERE id=?",
                    (proc.pid, L.proc_tag(proc.pid), now, r["lease_id"]))
        con.execute("UPDATE jetjobs SET status='running', started_at=?, pgid=?, workdir=?, log_path=?, cores=? WHERE id=?",
                    (now, proc.pid, wd, log_p, lease["cores"], r["id"]))
        if r["board_id"]:
            res = self._report(r["id"], {"id": r["board_id"], "status": "running", "ran_sha": r["target_sha"]})
            if res and res.get("status") == "cancelled":           # 送單的人取消了
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except OSError:
                    pass
                proc.wait()
                row = con.execute("SELECT * FROM jetjobs WHERE id=?", (r["id"],)).fetchone()
                self._finish(row, "cancelled", None, "送單的人取消")

    def _poll(self, r):
        con = self.s.con
        proc = self.procs.get(r["id"])
        if proc is None and r["id"] in self.adopted:          # 換版接回的：群組還在就繼續等，沒了讀結束碼檔
            con.execute("UPDATE leases SET heartbeat_at=? WHERE id=? AND status='granted'", (self.s.clock(), r["lease_id"]))
            if L._group_alive(self.adopted[r["id"]]):
                return
            self.adopted.pop(r["id"], None)
            rc = None
            try:
                with open(os.path.join(self.cfg.state_dir, "jetjobs", str(r["id"]), "rc")) as f:
                    rc = int(f.read().strip())
            except (OSError, ValueError):
                pass
            timed_out = self._timed_out(r)
            self._finish(r, "timeout" if timed_out else ("infra" if rc is None else ("pass" if rc == 0 else "fail")), rc,
                         "超過最長時間被收回" if timed_out else ("接回後行程被停掉，沒有結束碼" if rc is None else None))
            return
        if proc is None:
            self._finish(r, "interrupted", None, "排隊器沒有這個行程（換版？）")
            return
        con.execute("UPDATE leases SET heartbeat_at=? WHERE id=? AND status='granted'", (self.s.clock(), r["lease_id"]))
        rc = proc.poll()
        if rc is None:
            return
        if r["id"] in self.cancelling:
            self.cancelling.discard(r["id"])
            self._finish(r, "cancelled", rc, "送單的人取消（開跑後）")
            return
        timed_out = self._timed_out(r)
        self._finish(r, "timeout" if timed_out else ("pass" if rc == 0 else "fail"), rc,
                     "超過最長時間被收回" if timed_out else None)

    def _timed_out(self, r) -> bool:
        lease = self.s.con.execute("SELECT status, deadline, reap_status FROM leases WHERE id=?", (r["lease_id"],)).fetchone()
        return lease is not None and (lease["status"] == "expired" or lease["reap_status"] == "expired" or
                                      (lease["deadline"] is not None and self.s.clock() >= lease["deadline"]))

    # ---------- 收尾 ----------
    def _finish(self, r, status: str, rc: Optional[int], why: Optional[str]) -> None:
        con, now = self.s.con, self.s.clock()
        rid = r["id"]
        lf = self.logs.pop(rid, None)
        if lf:
            lf.close()
        self.procs.pop(rid, None)
        self.adopted.pop(rid, None)
        if r["lease_id"]:                                     # 先還核（行程已結束），再整理輸出、回報看板
            L.release(con, now, {"id": r["lease_id"]})           # 收回中（逾時、取消）就照收回的狀態記
            self.s.leases.release_now(r["lease_id"])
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
            try:
                ctx.__exit__(None, None, None)
            except Exception:
                pass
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
        for rid, p in list(self.procs.items()):
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except OSError:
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
