"""資源池租約（docs/LEASES.md）：任何工作先宣告要幾顆核、預估跑多久，排隊器維護核池與請求佇列。

- 寫入（ops 呼叫，HTTP 執行緒經寫入佇列進主行程）：request／heartbeat／release 只改資料庫。
- 主迴圈每輪呼叫 step(sched)：收回逾時與失聯的租約、照（優先序, 送出時間）配核。
- 排頭保留：排最前面但核不夠的租約，擋住比它低優先的新工作（blocks()），不中途殺人搶核。
"""
import os
import re
import signal
import time
from typing import Any, Dict, List, Optional

PRIOS = {"urgent": 0, "selftest": 1, "normal": 2, "background": 3}
PRIO_NAMES = {v: k for k, v in PRIOS.items()}
HARD_MAX_S = 86400
ACTIVE = ("waiting", "granted")
LOW_UTIL = 0.3          # 用量低於三成算多要了核
LOW_UTIL_MIN_S = 60     # 跑不到這麼久的不評
TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")

# 排隊器自己的工作對應的優先序（沒列到的當 selftest）
KIND_PRIO = {"selftest": 1, "recheck": 1, "point": 1, "probe": 1, "pretry": 1, "adhoc": 1,
             "nightly": 3, "baseline": 3, "loopprobe": 3}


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
    whole = args.get("whole", 0)
    if whole not in (0, 1, True, False):
        raise LeaseError("whole 只能是 true 或 false")
    whole = 1 if whole in (1, True) else 0
    token = _token(args)
    if token:                              # 同一個憑證只建一張：重送不會多出一張
        row = con.execute("SELECT id, status FROM leases WHERE client_token=?", (token,)).fetchone()
        if row is not None:
            return {"id": row["id"], "status": row["status"]}
    cur = con.execute("INSERT INTO leases(owner,units,est_s,max_s,prio,note,status,requested_at,client_token,whole) "
                      "VALUES(?,?,?,?,?,?,'waiting',?,?,?)", (owner, units, est, mx, PRIOS[prio], note, now, token, whole))
    return {"id": cur.lastrowid, "status": "waiting"}


def _token(args: Dict[str, Any]) -> Optional[str]:
    t = args.get("token")
    if t is None or t == "":
        return None
    if not isinstance(t, str) or not TOKEN_RE.match(t):
        raise LeaseError("token 只能是 8～64 個英數字、-、_")
    return t


def query_token(con, token: str) -> Dict[str, Any]:
    """用命令列送單時帶的憑證查租約（POST /lease 回 202、還沒拿到 id 時用）。"""
    if not TOKEN_RE.match(token or ""):
        raise LeaseError("token 不對")
    row = con.execute("SELECT * FROM leases WHERE client_token=?", (token,)).fetchone()
    if row is None:
        raise LeaseError("還沒有這個憑證的租約", 404)
    return describe(row)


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
    pgid = args.get("pgid")
    if pgid is not None and (isinstance(pgid, bool) or not isinstance(pgid, int) or pgid <= 1):
        raise LeaseError("pgid 不對")
    con.execute("UPDATE leases SET heartbeat_at=?, pgid=COALESCE(?, pgid) WHERE id=?", (now, pgid, row["id"]))
    return describe(con.execute("SELECT * FROM leases WHERE id=?", (row["id"],)).fetchone(), now)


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
        return describe(row)
    sql = "SELECT * FROM leases" + (" WHERE status IN ('waiting','granted')" if active_only else "") + " ORDER BY id DESC LIMIT 200"
    return [describe(r) for r in con.execute(sql)]


def stats(con, since: float) -> List[Dict[str, Any]]:
    """每個 owner 的租約用量：幾張、平均要幾顆實體核、平均用量、低用量張數。"""
    rows = con.execute(
        "SELECT owner, COUNT(*) n, AVG(units) units, SUM(COALESCE(whole,0)) whole_n, AVG(util) util, "
        "SUM(CASE WHEN util IS NOT NULL AND util < ? THEN 1 ELSE 0 END) low, "
        "SUM(COALESCE(ended_at, granted_at) - granted_at) secs "
        "FROM leases WHERE granted_at IS NOT NULL AND granted_at >= ? GROUP BY owner ORDER BY owner",
        (LOW_UTIL, since))
    return [{k: r[k] for k in r.keys()} for r in rows]


# ---------- 主迴圈 ----------
def _eff_prio(row, now, aging_s) -> int:
    p = row["prio"]
    if p == PRIOS["background"]:                       # 背景單等多久都是背景，不升級
        return p
    if aging_s and row["status"] == "waiting":
        p -= int((now - row["requested_at"]) // aging_s)
    return max(p, 0)


def sample_cpu(pgid: int) -> float:
    from .cores import group_cpu_seconds
    return group_cpu_seconds(pgid)


def _kill_group(pgid: int, sig) -> None:
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass


class LeaseBook:
    """主行程裡的租約狀態：哪些租約占著哪些核（記憶體），配合資料庫。"""

    def __init__(self, sched):
        self.s = sched
        self.held: Dict[int, List[int]] = {}      # 租約 id → 占著的邏輯核
        self.whole: Dict[int, int] = {}           # 租約 id → 是不是整顆獨佔（1）
        self.term_sent: Dict[int, float] = {}     # 逾時已送 SIGTERM 的時間
        self.cpu: Dict[int, float] = {}           # 租約行程群組最近一次量到的累計 CPU 秒數
        self.block_prio: Optional[int] = None     # 排頭租約的有效優先序（核不夠時），比它低的新工作不派
        self._recovered = False

    def _recover(self):
        """換版重啟：已核准的租約把核重新記成占用。
        整顆獨佔的照舊整顆占用；執行緒租約只占列出的執行緒（同核另一條的租約不受影響）。"""
        self._recovered = True
        for r in self.s.con.execute("SELECT * FROM leases WHERE status='granted'"):
            cores = [int(x) for x in (r["cores"] or "").split(",") if x]
            ok = bool(cores) and (self.s.pool.reserve(cores) if r["whole"] else self.s.pool.reserve_threads(cores))
            if ok:
                self.held[r["id"]] = cores
                self.whole[r["id"]] = int(r["whole"] or 0)
            else:
                _end(self.s.con, r["id"], "lost", self.s.clock(), "換版後核已被占用，收回")

    def step(self) -> None:
        s, con, cfg = self.s, self.s.con, self.s.cfg
        now = s.clock()
        if not self._recovered:
            self._recover()
        # 1. 結束了的租約：放核；拿到核的檢查逾時與心跳
        rows = {}
        if self.held:
            q = "SELECT * FROM leases WHERE id IN (%s)" % ",".join("?" * len(self.held))
            rows = {r["id"]: r for r in con.execute(q, tuple(self.held))}
        for lid in list(self.held):
            r = rows.get(lid)
            if r is None or r["status"] != "granted":
                self._drop(lid)
                self.term_sent.pop(lid, None)
                if r is not None:
                    self._finalize(lid)
                continue
            if r["pgid"]:
                try:
                    v = sample_cpu(r["pgid"])
                    if v:
                        self.cpu[lid] = max(self.cpu.get(lid, 0.0), v)
                except Exception:
                    pass
            hb = r["heartbeat_at"] or r["granted_at"]
            if r["deadline"] is not None and now >= r["deadline"]:
                if r["pgid"]:
                    t = self.term_sent.get(lid)
                    if t is None:
                        _kill_group(r["pgid"], signal.SIGTERM)
                        self.term_sent[lid] = now
                        continue
                    if now - t < cfg.lease_grace_s:
                        continue
                    _kill_group(r["pgid"], signal.SIGKILL)
                _end(con, lid, "expired", now, f"超過最長 {int(r['max_s'])} 秒")
                self._drop(lid)
                self.term_sent.pop(lid, None)
                self._finalize(lid)
            elif cfg.lease_heartbeat_s and now - hb > cfg.lease_heartbeat_s:
                _end(con, lid, "lost", now, f"{cfg.lease_heartbeat_s} 秒沒心跳")
                self._drop(lid)
                self._finalize(lid)
        # 2. 配核：照有效優先序、送出時間。排頭配不到核時不全停：後面的小單符合回填條件
        #    （預估結束早於大單預計開始、或授予後仍空得出大單要的單位、且大單等候未超過上限）就照派。
        self.block_prio = None
        waiting = list(con.execute("SELECT * FROM leases WHERE status='waiting'"))
        waiting.sort(key=lambda r: (_eff_prio(r, now, cfg.lease_aging_s), r["requested_at"], r["id"]))
        seg = "main" if cfg.background else None
        total = self.s.pool.capacity(seg) if self._thread_mode() else (
            len(s.pool.segment_units(seg)) if hasattr(s.pool, "segment_units") else len(s.pool.all))

        def grant(r, cores):
            mx = min(r["max_s"], cfg.lease_max_s)
            con.execute("UPDATE leases SET status='granted', cores=?, granted_at=?, deadline=?, heartbeat_at=? WHERE id=?",
                        (",".join(map(str, cores)), now, now + mx, now, r["id"]))
            self.held[r["id"]] = cores
            self.whole[r["id"]] = int(r["whole"] or 0)

        _reserve = getattr(s, "_selftest_reserve_units", None)
        reserve_units = _reserve() if callable(_reserve) else 0

        def grant_checked(r):
            """配核、但不吃掉留給已放行自測的核：普通／背景租約拿完剩下的空核少於保留數就還回去先等。
            緊急與自測優先序的租約照常先配（它們本來就排在自測前面或同級）。"""
            cores = self._take(r, seg)
            if not cores:
                return False
            if reserve_units and _eff_prio(r, now, cfg.lease_aging_s) > PRIOS["selftest"] \
                    and s.pool.free_count(seg) < reserve_units:
                self.held[r["id"]] = cores
                self.whole[r["id"]] = int(r["whole"] or 0)
                self._drop(r["id"])
                return False
            grant(r, cores)
            return True

        head = None          # 第一張配不到核的排頭租約（row）
        shadow = None        # 它預計能開始的時間（epoch）
        for r in waiting:
            if r["units"] > total:
                _end(con, r["id"], "cancelled", now, f"要 {r['units']} 顆，池裡只有 {total} 顆，永遠配不到")
                continue
            if head is None:
                if grant_checked(r):
                    continue
                head = r
                self.block_prio = _eff_prio(r, now, cfg.lease_aging_s)
                shadow = self._shadow_time(head, seg, now)
                continue
            if not self._backfill_ok(r, head, shadow, seg, now):
                continue
            grant_checked(r)

    def _drop(self, lid: int) -> None:
        """租約結束：照它當初的語意放核（執行緒租約只放自己的執行緒，整顆的放整個實體核）。"""
        cores = self.held.pop(lid, None)
        whole = self.whole.pop(lid, 0)
        if cores is None:
            return
        if whole or not self._thread_mode():
            self.s.pool.release(cores)
        else:
            self.s.pool.release_threads(cores)

    def _thread_mode(self) -> bool:
        return getattr(self.s.cfg, "lease_unit", "thread") == "thread"

    def _take(self, r, seg) -> List[int]:
        """照租約語意拿核：執行緒模式拿 units 條執行緒（whole＝整顆獨佔）；實體模式照舊拿 units 顆實體核。"""
        if self._thread_mode():
            return self.s._acquire_threads(int(r["units"]), bool(r["whole"]), seg)
        return self.s._acquire(int(r["units"]), None, seg)

    def _free_threads(self, seg) -> int:
        return self.s.pool.free_threads(seg)

    def _threads_per_unit(self, seg) -> int:
        p = self.s.pool
        if not hasattr(p, "segment_units"):
            return 1
        us = p.segment_units(seg)
        return max(1, sum(len(u) for u in us) // max(1, len(us)))

    def _need_threads(self, r, seg) -> int:
        u, tpu = int(r["units"]), self._threads_per_unit(seg)
        if not self._thread_mode():
            return u * tpu                     # 舊語意：一張租約占整顆實體核（全部執行緒）
        return u * tpu if r["whole"] else u

    def _shadow_time(self, head, seg, now) -> float:
        """排頭大單預計能開始的時間：照已授予租約的 granted_at＋est 推算，
        依結束時間先後累計它會還回來的執行緒數，補滿缺口（大單要的減掉現在空的）那一刻。"""
        s = self.s
        free = self._free_threads(seg)
        deficit = self._need_threads(head, seg) - free
        if deficit <= 0:
            return now                # 現在就夠，配不到是別的原因（碎片）：不回填
        events = []
        if self.held:
            q = "SELECT granted_at, est_s, cores FROM leases WHERE id IN (%s)" % ",".join("?" * len(self.held))
            for r in s.con.execute(q, tuple(self.held)):
                if r["granted_at"]:
                    events.append((r["granted_at"] + float(r["est_s"]), len((r["cores"] or "").split(","))))
        events.sort()
        got = 0
        for t, u in events:
            got += u
            if got >= deficit:
                return max(t, now)
        return max([t for t, _ in events], default=now)

    def _backfill_ok(self, r, head, shadow, seg, now) -> bool:
        """小單 r 能不能在大單 head 之前先派：大單等候未超過上限，且（預估結束不晚於大單預計開始，
        或授予後空閒執行緒仍夠大單要的數量）。"""
        cfg = self.s.cfg
        max_wait = getattr(cfg, "lease_backfill_max_wait_s", 1800)
        if not max_wait:
            return False
        if now - head["requested_at"] > max_wait:
            return False              # 等太久了：停回填，讓大單第一個拿到核，不餓死
        if now + float(r["est_s"]) <= shadow:
            return True
        need_r = self._need_threads(r, seg)
        return self._free_threads(seg) - need_r >= self._need_threads(head, seg)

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
        return {"held": {str(k): v for k, v in self.held.items()},
                "block_prio": PRIO_NAMES.get(self.block_prio) if self.block_prio is not None else None}
