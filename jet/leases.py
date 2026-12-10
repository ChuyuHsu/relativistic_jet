"""資源池租約（docs/LEASES.md）：任何工作先宣告要幾顆核、預估跑多久，排隊器維護核池與請求佇列。

- 寫入（ops 呼叫，HTTP 執行緒經寫入佇列進主行程）：request／heartbeat／release 只改資料庫。
- 主迴圈每輪呼叫 step(sched)：收回逾時與失聯的租約、照（優先序, 送出時間）配核。
- 收回（逾時、沒心跳、客戶端行程不在、群組都結束、重開機）一律走 _begin_reap → _reap_step：
  驗身（行程號沒被重用）→ SIGTERM → lease_grace_s 後 SIGKILL → 群組真的沒了才放核；
  兩倍寬限還殺不掉就把核標成待查（不出租），等群組消失才放。每次收回記一行 lease_reap。
- 排頭保留：排最前面但核不夠的租約，擋住比它低優先的新工作（blocks()），不中途殺人搶核。
"""
import logging
import os
import signal
import time
from typing import Any, Dict, List, Optional

PRIOS = {"urgent": 0, "selftest": 1, "normal": 2, "background": 3}
PRIO_NAMES = {v: k for k, v in PRIOS.items()}
HARD_MAX_S = 86400
ACTIVE = ("waiting", "granted")
LOW_UTIL = 0.3          # 用量低於三成算多要了核
LOW_UTIL_MIN_S = 60     # 跑不到這麼久的不評

# 排隊器自己的工作對應的優先序（沒列到的當 selftest）
KIND_PRIO = {"selftest": 1, "recheck": 1, "point": 1, "probe": 1, "pretry": 1, "adhoc": 1,
             "nightly": 3, "baseline": 3, "loopprobe": 3}


log = logging.getLogger("jet.leases")
REAPING = ("pending", "term", "stuck")


class LeaseError(Exception):
    def __init__(self, message: str, code: int = 400):
        super().__init__(message)
        self.code = code


def _num(args, key, default=None, lo=None):
    v = args.get(key, default)
    if v is None:
        raise LeaseError(f"缺 {key}")
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise LeaseError(f"{key} 必須是數字")
    if lo is not None and v < lo:
        raise LeaseError(f"{key} 必須 ≥ {lo}")
    return v


def request(con, now: float, args: Dict[str, Any]) -> Dict[str, Any]:
    owner = str(args.get("owner") or "").strip()
    if not owner or len(owner) > 64:
        raise LeaseError("owner 必填（64 字內）")
    units = int(_num(args, "cores", lo=1))
    est = float(_num(args, "est_s", lo=1))
    mx = float(_num(args, "max_s", est * 2, lo=1))
    mx = min(max(mx, est), HARD_MAX_S)
    prio = args.get("prio", "normal")
    if prio not in PRIOS:
        raise LeaseError(f"prio 只能是 {'／'.join(PRIOS)}")
    note = str(args.get("note") or "")[:200]
    cur = con.execute("INSERT INTO leases(owner,units,est_s,max_s,prio,note,status,requested_at) "
                      "VALUES(?,?,?,?,?,?,'waiting',?)", (owner, units, est, mx, PRIOS[prio], note, now))
    return {"id": cur.lastrowid, "status": "waiting", "mark": mark_of(con, cur.lastrowid)}


def _need(con, args):
    try:
        lid = int(args.get("id"))
    except (TypeError, ValueError):
        raise LeaseError("id 必填")
    row = con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
    if row is None:
        raise LeaseError("沒有這個租約", 404)
    return row


def heartbeat(con, now: float, args: Dict[str, Any]) -> Dict[str, Any]:
    row = _need(con, args)
    if row["status"] not in ACTIVE:
        raise LeaseError(f"租約已結束（{row['status']}）", 409)
    if row["reap"] in REAPING:
        raise LeaseError(f"租約收回中（{row['reap_reason']}）", 409)
    pgid, cpid = args.get("pgid"), args.get("client_pid")
    for k, v in (("pgid", pgid), ("client_pid", cpid)):
        if v is not None and (isinstance(v, bool) or not isinstance(v, int) or v <= 1):
            raise LeaseError(f"{k} 不對")
    con.execute("UPDATE leases SET heartbeat_at=? WHERE id=?", (now, row["id"]))
    if pgid is not None and (pgid != row["pgid"] or row["pgid_tag"] is None):
        con.execute("UPDATE leases SET pgid=?, pgid_tag=? WHERE id=?", (pgid, proc_tag(pgid), row["id"]))
    if cpid is not None and (cpid != row["client_pid"] or row["client_tag"] is None):
        con.execute("UPDATE leases SET client_pid=?, client_tag=? WHERE id=?", (cpid, proc_tag(cpid), row["id"]))
    d = describe(con.execute("SELECT * FROM leases WHERE id=?", (row["id"],)).fetchone(), now)
    d["mark"] = mark_of(con, row["id"])
    return d


def release(con, now: float, args: Dict[str, Any]) -> Dict[str, Any]:
    """歸還（已核准）或取消（等待中）。核的實際釋放在下一輪 step。"""
    row = _need(con, args)
    cpu = args.get("cpu_s")
    if cpu is not None:
        if isinstance(cpu, bool) or not isinstance(cpu, (int, float)) or cpu < 0:
            raise LeaseError("cpu_s 必須是非負數字")
        con.execute("UPDATE leases SET cpu_s=? WHERE id=? AND status='granted'", (float(cpu), row["id"]))
    if row["status"] == "waiting":
        _end(con, row["id"], "cancelled", now, "取消")
    elif row["status"] == "granted" and row["reap"] in REAPING:     # 收回中才來歸還：照收回的狀態記
        _end(con, row["id"], row["reap_status"] or "lost", now, row["reap_reason"] or "收回")
    elif row["status"] == "granted":
        _end(con, row["id"], "released", now, "歸還")
    return {"id": row["id"], "status": con.execute("SELECT status FROM leases WHERE id=?", (row["id"],)).fetchone()[0]}


def _end(con, lid, status, now, reason):
    con.execute("UPDATE leases SET status=?, ended_at=?, end_reason=? WHERE id=? AND status IN ('waiting','granted')",
                (status, now, reason, lid))


def describe(row, now: Optional[float] = None) -> Dict[str, Any]:
    d = {k: row[k] for k in row.keys()}
    d["prio"] = PRIO_NAMES.get(row["prio"], row["prio"])
    d["cores"] = [int(x) for x in row["cores"].split(",")] if row["cores"] else []
    return d


def query(con, lid: Optional[int] = None, active_only: bool = True) -> Any:
    if lid is not None:
        row = con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
        if row is None:
            raise LeaseError("沒有這個租約", 404)
        d = describe(row)
        d["mark"] = mark_of(con, lid)
        return d
    sql = "SELECT * FROM leases" + (" WHERE status IN ('waiting','granted') OR reap IN ('pending','term','stuck')"
                                    if active_only else "") + " ORDER BY id DESC LIMIT 200"
    return [describe(r) for r in con.execute(sql)]


def stats(con, since: float) -> List[Dict[str, Any]]:
    """每個 owner 的租約用量：幾張、平均要幾顆實體核、平均用量、低用量張數。"""
    rows = con.execute(
        "SELECT owner, COUNT(*) n, AVG(units) units, AVG(util) util, "
        "SUM(CASE WHEN util IS NOT NULL AND util < ? THEN 1 ELSE 0 END) low, "
        "SUM(COALESCE(ended_at, granted_at) - granted_at) secs "
        "FROM leases WHERE granted_at IS NOT NULL AND granted_at >= ? GROUP BY owner ORDER BY owner",
        (LOW_UTIL, since))
    return [{k: r[k] for k in r.keys()} for r in rows]


# ---------- 主迴圈 ----------
def _eff_prio(row, now, aging_s) -> int:
    p = row["prio"]
    if aging_s and row["status"] == "waiting":
        p -= int((now - row["requested_at"]) // aging_s)
    return max(p, 0)


def sample_cpu(pgid: int) -> float:
    from .cores import group_cpu_seconds
    return group_cpu_seconds(pgid)


def _kill_group(pgid: int, sig) -> None:
    """送訊號給整個群組，連同自己 setpgid 脫離群組、但還在同一個工作階段的子行程。"""
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass
    try:
        from .cores import group_members
        for p in group_members(pgid):
            if p.pgrp != pgid and p.pid > 1:
                try:
                    os.kill(p.pid, sig)
                except OSError:
                    pass
    except Exception:
        pass


def boot_id() -> str:
    """這次開機的編號；重開機後不同，用來認出「上一次開機的行程號」。"""
    try:
        with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as f:
            return f.read().strip()
    except OSError:
        return "-"


def proc_tag(pid: int) -> Optional[str]:
    """行程的身分「開機編號:啟動時間（開機後的 tick）」；行程不在或讀不到回 None。"""
    try:
        with open(f"/proc/{int(pid)}/stat", encoding="utf-8", errors="replace") as f:
            text = f.read()
        rest = text[text.rindex(")") + 2:].split()
        if rest[0] in ("Z", "X"):
            return None
        return f"{boot_id()}:{rest[19]}"
    except (OSError, ValueError, IndexError):
        return None


def _group_alive(pgid: int, procs=None) -> bool:
    """群組（含同一工作階段）裡還有活行程；殭屍不算。"""
    from .cores import group_members
    return bool(group_members(pgid, procs))


def ident(pid: int, tag: Optional[str]) -> str:
    """比對登記時的身分：same＝同一個行程還在；gone＝領頭已經不在（行程號在群組還有人時不會被重用，所以殺群組安全）；
    reused＝行程號已經是別的行程；other_boot＝登記在上一次開機；unknown＝登記時沒讀到身分。"""
    if not tag:
        return "unknown"
    if tag.split(":", 1)[0] != boot_id():
        return "other_boot"
    now = proc_tag(pid)
    if now is None:
        return "gone"
    if now != tag:
        return "reused"
    if not _is_group_leader(pid):        # 登記的行程號不是群組或工作階段的領頭：群組在不在無法從行程表判斷，照舊只看時間
        return "unknown"
    return "same"


def _is_group_leader(pid: int) -> bool:
    try:
        with open(f"/proc/{int(pid)}/stat", encoding="utf-8", errors="replace") as f:
            text = f.read()
        rest = text[text.rindex(")") + 2:].split()
        return int(rest[2]) == pid or int(rest[3]) == pid
    except (OSError, ValueError, IndexError):
        return False


def protected(pgid: Optional[int]) -> bool:
    """絕不殺：沒登記、pgid ≤ 1、排隊器自己的群組或工作階段。"""
    if not pgid or pgid <= 1:
        return True
    try:
        return pgid in (os.getpgrp(), os.getpid(), os.getsid(0))
    except OSError:
        return True


def client_gone(row) -> bool:
    """登記過客戶端行程、而且確定它已經不在（結束、被殺、重開機、行程號被別人用）。沒登記的不算。"""
    if not row["client_pid"] or not row["client_tag"]:
        return False
    return ident(row["client_pid"], row["client_tag"]) in ("gone", "reused", "other_boot")


def begin_reap(con, lid: int, status: str, reason: str) -> None:
    """標成要收回；下一輪 step 停行程、群組沒了才放核，收完記成 status。已在收回中的不動。"""
    con.execute("UPDATE leases SET reap='pending', reap_status=?, reap_reason=? WHERE id=? AND reap IS NULL",
                (status, reason, lid))


def boot_time() -> float:
    """這次開機的時間（牆上時鐘，/proc/stat 的 btime）；讀不到回 0。"""
    try:
        with open("/proc/stat", encoding="ascii") as f:
            for line in f:
                if line.startswith("btime "):
                    return float(line.split()[1])
    except (OSError, ValueError):
        pass
    return 0.0


MARK = "JET_LEASE_ID"


def instance(con) -> str:
    r = con.execute("SELECT value FROM meta WHERE key='instance_id'").fetchone()
    return r[0] if r else "-"


def mark_of(con, lid: int) -> str:
    """租約記號的值「資料庫編號:租約號」：不同排隊器（例如測試用的）不會撞號。"""
    return f"{instance(con)}:{lid}"


_MARK_CACHE: Dict[Any, Optional[str]] = {}     # (pid, 啟動時間) → 記號（沒有就 None）：環境變數只在 exec 時定，讀一次就好


def marker_pids(procs=None) -> Dict[str, List[int]]:
    """掃同一個使用者的行程，找環境變數帶租約記號（JET_LEASE_ID=<資料庫編號:租約號>）的：記號 → 活行程。
    客戶端開指令時放這個記號，指令自己 setsid、放背景、跑出群組的子行程也找得到。殭屍、排隊器自己那一群不算。"""
    from .cores import scan_procs
    procs = scan_procs() if procs is None else procs
    out: Dict[str, List[int]] = {}
    uid, me = os.getuid(), os.getpid()
    mine = {os.getpgrp(), os.getsid(0)}
    key = (MARK + "=").encode()
    live = set()
    for p in procs:
        if p.pid == me or p.state in ("Z", "X") or p.pgrp in mine or p.sid in mine:
            continue
        k = (p.pid, p.start)
        live.add(k)
        if k not in _MARK_CACHE:
            val = None
            try:
                if os.stat(f"/proc/{p.pid}").st_uid == uid:
                    with open(f"/proc/{p.pid}/environ", "rb") as f:
                        env = f.read()
                    i = env.find(key)
                    if i >= 0 and (i == 0 or env[i - 1] == 0):
                        v = env[i + len(key):].split(b"\0", 1)[0].decode("ascii", "replace")
                        val = v if ":" in v else None
            except OSError:
                pass
            _MARK_CACHE[k] = val
        if _MARK_CACHE[k]:
            out.setdefault(_MARK_CACHE[k], []).append(p.pid)
    for k in [k for k in _MARK_CACHE if k not in live]:
        del _MARK_CACHE[k]
    return out


def _kill_pid(pid: int, sig) -> None:
    try:
        os.kill(pid, sig)
    except OSError:
        pass


class LeaseBook:
    """主行程裡的租約狀態：哪些租約占著哪些核（記憶體），配合資料庫。

    年齡與心跳一律用單調時鐘算（系統時間被調不會誤收）；資料庫裡的牆上時間只在第一次看到時換算一次。"""

    def __init__(self, sched):
        self.s = sched
        self.held: Dict[int, List[int]] = {}      # 租約 id → 占著的邏輯核（含收回中、待查的）
        self.cpu: Dict[int, float] = {}           # 租約行程群組最近一次量到的累計 CPU 秒數
        self.block_prio: Optional[int] = None     # 排頭租約的有效優先序（核不夠時），比它低的新工作不派
        self.seen: Dict[int, Any] = {}            # 租約 id →（看到的 heartbeat_at, 換算成單調時鐘的心跳時間）
        self.granted_m: Dict[int, float] = {}     # 租約 id → 核准時間（單調時鐘）
        self.reap_m: Dict[int, float] = {}        # 租約 id → 開始停行程的時間（單調時鐘）
        self.empty: Dict[int, int] = {}           # 租約 id → 連續幾輪名下沒有活行程
        self.ever: set = set()                    # 看過名下有活行程的租約
        self._snap: List[Any] = []                # 這一輪的行程表（scan_procs）
        self.head: Optional[Dict[str, Any]] = None   # 排頭卡住的租約：id、從何時開始（單調時鐘）、等什麼
        real = getattr(sched, "clock", None) is time.time
        self.mono = time.monotonic if real else sched.clock
        self.boot = boot_time if real else (lambda: 0.0)   # 假時鐘（測試）時不比開機時間；測試可換
        self._recovered = False
        self.inst = instance(sched.con)
        os.environ.pop(MARK, None)                # 排隊器自己（和它開的測試）不帶租約記號，免得被當成某張租約的行程
        if not sched.cfg.lease_heartbeat_s:
            log.warning("limits.lease_heartbeat_s=0：客戶端活著但卡死的租約永遠不會收回（客戶端不在、群組結束照樣會收）")

    # ---------- 時間 ----------
    def _m(self, wall: Optional[float]) -> float:
        """牆上時間換成單調時鐘（以現在為準，只在第一次看到時換一次）。"""
        if wall is None:
            return self.mono()
        return self.mono() - max(self.s.clock() - wall, 0.0)

    def _hb_age(self, r) -> Optional[float]:
        hb = r["heartbeat_at"]
        if hb is None:
            return None
        old = self.seen.get(r["id"])
        if old is None or old[0] != hb:
            old = (hb, self._m(hb))
            self.seen[r["id"]] = old
        return self.mono() - old[1]

    def _free(self, lid: int) -> None:
        cores = self.held.pop(lid, None)
        if cores:
            self.s.pool.release(cores)
        for d in (self.seen, self.granted_m, self.reap_m, self.empty):
            d.pop(lid, None)
        self.ever.discard(lid)

    def release_now(self, lid: int) -> None:
        """客戶端（排隊器自己的測試單）確認行程都結束、已歸還：當輪放核，不等下一輪。"""
        r = self.s.con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
        if r is None or lid not in self.held or r["status"] in ACTIVE or r["reap"] in REAPING:
            return
        from .cores import scan_procs
        self._snap = scan_procs()
        if self._procs(r, marker_pids(self._snap))[2]:                   # 名下還有活行程：交給下一輪照收回停掉
            return
        self._free(lid)
        self._finalize(lid)

    def _recover(self):
        """換版重啟：已核准與收回中的租約把核重新記成占用；之後第一輪就照常檢查客戶端、群組、重開機。"""
        self._recovered = True
        for r in self.s.con.execute("SELECT * FROM leases WHERE status='granted' OR reap IN ('pending','term','stuck')"):
            cores = [int(x) for x in (r["cores"] or "").split(",") if x]
            if cores and self.s.pool.reserve(cores):
                self.held[r["id"]] = cores
                if r["reap_at"] is not None:
                    self.reap_m[r["id"]] = self._m(r["reap_at"])
            elif r["status"] == "granted":
                _end(self.s.con, r["id"], "lost", self.s.clock(), "換版後核已被占用，收回")

    # ---------- 名下的行程 ----------
    def _procs(self, r, marks, procs=None):
        """(群組能不能動, 身分, 名下有沒有活行程)；活不活為 None＝身分無法確認（登記時沒讀到），照舊只看時間。"""
        pg = r["pgid"]
        idn = ident(pg, r["pgid_tag"]) if pg else None
        pg_ok = bool(pg) and not protected(pg) and idn in ("same", "gone", "unknown")
        m = marks.get(f"{self.inst}:{r['id']}", [])
        if pg_ok and idn == "unknown":
            return pg_ok, idn, (True if m else None)
        return pg_ok, idn, bool(m) or (pg_ok and _group_alive(pg, procs if procs is not None else self._snap))

    def _signal(self, r, pg_ok, marks, sig) -> None:
        if pg_ok:
            _kill_group(r["pgid"], sig)
        for pid in marks.get(f"{self.inst}:{r['id']}", []):
            if not protected(pid):
                _kill_pid(pid, sig)

    def _finish_reap(self, r, result: str) -> None:
        con, now, lid = self.s.con, self.s.clock(), r["id"]
        status, reason = r["reap_status"] or "lost", r["reap_reason"] or "收回"
        _end(con, lid, status, now, reason)
        secs = self.mono() - self.reap_m[lid] if lid in self.reap_m else 0.0
        con.execute("UPDATE leases SET reap='done' WHERE id=?", (lid,))
        self._log(r, reason, r["reap_sig"], secs, result)
        self._free(lid)
        self._finalize(lid)

    def _log(self, r, reason, sig, secs, result) -> None:
        from . import store
        line = (f"租約 #{r['id']}（{r['owner']}）{reason}：pgid {r['pgid'] or '-'}，訊號 {sig or '無'}，"
                f"{secs:.1f} 秒，{result}")
        log.info("%s", line)
        store.add_info_event(self.s.con, "lease_reap", None, line)

    def _reap_step(self, lid: int, marks) -> None:
        """收回一步：驗身 → TERM → 每輪看群組空了沒（空了就放核）→ 寬限後 KILL → 兩倍寬限還在就核待查。"""
        con, grace = self.s.con, self.s.cfg.lease_grace_s
        r = con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
        pg_ok, idn, alive = self._procs(r, marks)
        state = r["reap"]
        if state == "pending":
            self.reap_m[lid] = self.mono()
            if r["pgid"] and not pg_ok and not alive:
                why = "排隊器自己的群組或 pgid ≤ 1，不殺" if protected(r["pgid"]) else \
                      {"reused": "行程號已被別的行程用了，不殺", "other_boot": "登記在上一次開機，不殺"}.get(idn, "不殺")
                return self._finish_reap(r, why + "，只放核")
            if not r["pgid"] and not alive:
                return self._finish_reap(r, "沒登記行程群組，只放核")
            if alive is False:
                return self._finish_reap(r, "名下行程已經都結束")
            self._signal(r, pg_ok, marks, signal.SIGTERM)
            con.execute("UPDATE leases SET reap='term', reap_at=?, reap_sig='TERM' WHERE id=?", (self.s.clock(), lid))
            return
        el = self.mono() - self.reap_m.setdefault(lid, self.mono())
        if state == "term":
            if alive is False:
                return self._finish_reap(r, "行程已停")
            sig = r["reap_sig"] or "TERM"
            if el >= grace and "KILL" not in sig:
                self._signal(r, pg_ok, marks, signal.SIGKILL)
                sig += "+KILL"
                con.execute("UPDATE leases SET reap_sig=? WHERE id=?", (sig, lid))
                if alive is None:                               # 身分無法確認：照舊寬限到了送 KILL 就放
                    r = con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
                    return self._finish_reap(r, "寬限到了送 KILL（登記時沒讀到身分，無法確認群組已空）")
            if el >= 2 * grace and alive:
                reason = (r["reap_reason"] or "收回") + "；行程殺不掉，核待查不出租"
                _end(con, lid, r["reap_status"] or "lost", self.s.clock(), reason)
                con.execute("UPDATE leases SET reap='stuck', reap_reason=? WHERE id=?", (reason, lid))
                self._log(r, reason, sig, el, f"核 {r['cores']} 標成待查，群組消失才放回")
            return
        if state == "stuck":
            if not alive:
                self._finish_reap(r, "待查的行程已消失，核放回")
            else:
                self._signal(r, pg_ok, marks, signal.SIGKILL)

    def step(self) -> None:
        s, con, cfg = self.s, self.s.con, self.s.cfg
        now = s.clock()
        if not self._recovered:
            self._recover()
        from .cores import scan_procs
        self._snap = scan_procs() if self.held else []      # 這一輪共用一份行程表
        marks = marker_pids(self._snap) if self.held else {}
        bt = self.boot()
        # 1. 拿著核的租約：收回中的照步驟走；結束了的放核；拿到核的檢查逾時、客戶端、心跳、群組空了沒
        rows = {}
        if self.held:
            q = "SELECT * FROM leases WHERE id IN (%s)" % ",".join("?" * len(self.held))
            rows = {r["id"]: r for r in con.execute(q, tuple(self.held))}
        for lid in list(self.held):
            r = rows.get(lid)
            if r is None:
                self._free(lid)
                continue
            if r["reap"] in REAPING:
                self._reap_step(lid, marks)
                continue
            if r["status"] != "granted":                       # 歸還、取消：名下還有活行程（跑出群組的子行程）就照收回停掉
                pg_ok, idn, alive = self._procs(r, marks)
                if alive and idn != "unknown":
                    con.execute("UPDATE leases SET reap='pending', reap_status=?, reap_reason=? WHERE id=?",
                                (r["status"], (r["end_reason"] or r["status"]) + "後還有行程", lid))
                    self._reap_step(lid, marks)
                    continue
                self._free(lid)
                self._finalize(lid)
                continue
            if bt and r["granted_at"] and bt > r["granted_at"]:  # 整台重開機過：行程號已無意義，不殺任何東西
                _end(con, lid, "lost", now, "整台重開機過")
                self._log(r, "整台重開機過", None, 0.0, "不殺，只放核")
                self._free(lid)
                self._finalize(lid)
                continue
            pg_ok, idn, alive = self._procs(r, marks)
            if r["pgid"] and pg_ok:
                try:
                    v = sample_cpu(r["pgid"])
                    if v:
                        self.cpu[lid] = max(self.cpu.get(lid, 0.0), v)
                except Exception:
                    pass
            g = self.granted_m.setdefault(lid, self._m(r["granted_at"]))
            mx = (r["deadline"] - r["granted_at"]) if r["deadline"] is not None and r["granted_at"] else None
            hb_age = self._hb_age(r)
            why = None
            if mx is not None and self.mono() - g >= mx:
                why = ("expired", f"超過最長 {int(r['max_s'])} 秒")
            elif client_gone(r):
                why = ("lost", "客戶端行程不在了")
            elif cfg.lease_heartbeat_s and hb_age is not None and hb_age > cfg.lease_heartbeat_s:
                why = ("lost", f"{cfg.lease_heartbeat_s} 秒沒心跳")
            if why:
                begin_reap(con, lid, *why)
                self._reap_step(lid, marks)
                continue
            if alive:
                self.ever.add(lid)
                self.empty[lid] = 0
            elif alive is False and (lid in self.ever or (r["pgid"] and idn in ("gone", "reused", "other_boot"))):
                self.empty[lid] = self.empty.get(lid, 0) + 1
                if self.empty[lid] >= 2:                         # 連續兩輪名下沒有活行程：不等客戶端歸還
                    _end(con, lid, "released", now, "名下行程都結束了，客戶端沒歸還")
                    self._log(r, "名下行程都結束了", None, 0.0, "直接放核")
                    self._free(lid)
                    self._finalize(lid)
        # 2. 等核的：客戶端不在、或心跳過期（只看送過心跳的）就從隊伍拿掉
        waiting = []
        for r in con.execute("SELECT * FROM leases WHERE status='waiting'"):
            hb_age = self._hb_age(r)
            if client_gone(r):
                _end(con, r["id"], "cancelled", now, "排隊中客戶端行程不在了")
            elif cfg.lease_heartbeat_s and hb_age is not None and hb_age > cfg.lease_heartbeat_s:
                _end(con, r["id"], "cancelled", now, f"排隊中 {cfg.lease_heartbeat_s} 秒沒心跳")
            else:
                waiting.append(r)
                continue
            self.seen.pop(r["id"], None)
        # 3. 配核：照有效優先序、送出時間。排頭拿不到時記下保留的優先序（擋排隊器自家較低優先的工作），
        #    並回填：後面優先序不低於排頭、max_s 不超過 lease_backfill_max_s、現在配得到的單先給；
        #    排頭等超過 lease_backfill_hold_s 就停止回填，核一空先留給它（防餓死）。
        self.block_prio = None
        waiting.sort(key=lambda r: (_eff_prio(r, now, cfg.lease_aging_s), r["requested_at"], r["id"]))
        total = len(s.pool.segment_units("main")) if hasattr(s.pool, "segment_units") else len(s.pool.all)
        seg = "main" if cfg.background else None
        head = None
        for r in waiting:
            if r["units"] > total:
                _end(con, r["id"], "cancelled", now, f"要 {r['units']} 顆，池裡只有 {total} 顆，永遠配不到")
                continue
            if head is not None:                              # 排頭卡住：只看能不能回填
                if not self._may_backfill(r, head):
                    continue
            cores = s._acquire(r["units"], None, seg)
            if not cores:
                if head is None:
                    head = r
                    self.block_prio = _eff_prio(r, now, cfg.lease_aging_s)
                    self._note_head(r, seg)
                    if not self._backfill_open(r):
                        break
                continue
            self._grant(r, cores, now, backfill=head is not None)
        if head is None:
            self.head = None

    def _grant(self, r, cores, now, backfill=False) -> None:
        mx = min(r["max_s"], self.s.cfg.lease_max_s)
        self.s.con.execute("UPDATE leases SET status='granted', cores=?, granted_at=?, deadline=?, heartbeat_at=? WHERE id=?",
                           (",".join(map(str, cores)), now, now + mx, now, r["id"]))
        self.held[r["id"]] = cores
        self.granted_m[r["id"]] = self.mono()
        self.seen[r["id"]] = (now, self.mono())
        if backfill and self.head:
            log.info("回填：租約 #%s（%s，%s 顆）先跑，排頭 #%s 還在等", r["id"], r["owner"], r["units"], self.head["id"])

    # ---------- 排頭與回填 ----------
    def _backfill_open(self, head) -> bool:
        """排頭等得還不夠久：可以回填。等超過 lease_backfill_hold_s 就停（排頭換人重新起算）。"""
        hold = self.s.cfg.lease_backfill_hold_s
        return bool(self.head) and self.head["id"] == head["id"] and self.mono() - self.head["since"] < hold

    def _may_backfill(self, r, head) -> bool:
        cfg = self.s.cfg
        return (r["prio"] <= head["prio"]                         # 優先序比排頭低的不插到它前面
                and min(r["max_s"], cfg.lease_max_s) <= cfg.lease_backfill_max_s)   # 長單不回填

    def _free_info(self, seg):
        """(這段空幾顆, 扣掉外人占用後空幾顆, 背景核段空幾顆)；單位跟租約一樣（實體核池就是實體核）。"""
        pool, bad = self.s.pool, (self.s._bad or set())
        if hasattr(pool, "segment_units"):
            units = pool.segment_units(seg)
            free = [u for u in units if not (set(u) & pool.busy)]
            clean = [u for u in free if not (set(u) & bad)]
            bg = [u for u in getattr(pool, "bg_units", []) if not (set(u) & pool.busy)] if seg == "main" else []
            return len(free), len(clean), len(bg)
        cores = pool._segment(seg)
        free = [c for c in cores if c not in pool.busy]
        bg = [c for c in pool.all if c in pool.bg and c not in pool.busy] if seg == "main" else []
        return len(free), len([c for c in free if c not in bad]), len(bg)

    def _note_head(self, r, seg) -> None:
        """排頭配不到：記下它等什麼；換人或原因變了才記一行（不洗版）。"""
        free, clean, bg = self._free_info(seg)
        if free >= r["units"] > clean:
            why = f"空 {free} 顆，其中 {free - clean} 顆被排隊器以外的行程占用，可用 {clean} 顆"
        else:
            why = f"{'主核段' if seg else '池裡'}只空 {clean} 顆"
        if bg:
            why += f"（背景核段另空 {bg} 顆，租約不用）"
        if self.head is None or self.head["id"] != r["id"]:
            self.head = {"id": r["id"], "since": self.mono(), "why": None}
        self.head.update({"owner": r["owner"], "units": r["units"], "free": clean})
        if self.head["why"] != why:
            self.head["why"] = why
            line = f"排頭租約 #{r['id']}（{r['owner']}）要 {r['units']} 顆實體核配不到：{why}"
            log.info("%s", line)
            from . import store
            store.add_info_event(self.s.con, "lease_head_blocked", None, line)

    def _finalize(self, lid: int) -> None:
        """租約結束：算用量（客戶端回報的 CPU 秒數優先，沒有就用量到的），太低記一筆。"""
        con = self.s.con
        sampled = self.cpu.pop(lid, None)
        r = con.execute("SELECT * FROM leases WHERE id=?", (lid,)).fetchone()
        if r is None or r["util"] is not None or not r["granted_at"] or not r["cores"]:
            return
        cpu = r["cpu_s"] if r["cpu_s"] is not None else sampled
        if cpu is None:
            return
        secs = max((r["ended_at"] or self.s.clock()) - r["granted_at"], 1e-6)
        n = len(r["cores"].split(","))
        util = round(min(cpu / (secs * n), 1.0), 3)
        con.execute("UPDATE leases SET cpu_s=?, util=? WHERE id=?", (cpu, util, lid))
        if util < LOW_UTIL and secs >= LOW_UTIL_MIN_S:
            from . import store
            store.add_info_event(con, "lease_low_util", None,
                                 f"租約 #{lid}（{r['owner']}）要了 {r['units']} 顆實體核，{int(secs)} 秒只用了 {int(util * 100)}%")

    def blocks(self, kind: str) -> bool:
        """排隊器自己的新工作要不要讓：有更優先的租約在排頭等核。"""
        return self.block_prio is not None and self.block_prio < KIND_PRIO.get(kind, 1)

    def info(self) -> Dict[str, Any]:
        seg = "main" if self.s.cfg.background else None
        free, clean, bg = self._free_info(seg)
        head = None
        if self.head:
            head = {k: self.head[k] for k in ("id", "owner", "units", "why")}
            head["waited_s"] = round(self.mono() - self.head["since"], 1)
            head["backfill"] = self.mono() - self.head["since"] < self.s.cfg.lease_backfill_hold_s
        stuck = [{"id": r["id"], "owner": r["owner"], "cores": r["cores"], "reason": r["reap_reason"]}
                 for r in self.s.con.execute("SELECT * FROM leases WHERE reap='stuck'")]
        return {"held": {str(k): v for k, v in self.held.items()}, "stuck": stuck,
                "free_units": clean, "free_units_raw": free, "free_bg_units": bg, "head": head,
                "block_prio": PRIO_NAMES.get(self.block_prio) if self.block_prio is not None else None}
