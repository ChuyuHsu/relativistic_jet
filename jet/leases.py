"""資源池租約（docs/LEASES.md）：任何工作先宣告要幾顆核、預估跑多久，排隊器維護核池與請求佇列。

- 寫入（ops 呼叫，HTTP 執行緒經寫入佇列進主行程）：request／heartbeat／release 只改資料庫。
- 主迴圈每輪呼叫 step(sched)：收回逾時與失聯的租約、照（優先序, 送出時間）配核。
- 排頭保留：排最前面但核不夠的租約，擋住比它低優先的新工作（blocks()），不中途殺人搶核。
- 心跳逾時（lost）怎麼判（TOOL-JET-LOOP-SLOW）：主迴圈一輪可能跑很久（實例 189～298 秒），
  這段時間持有者沒有機會回報心跳——外部持有者的心跳要等下一輪 drain 才落庫，jetjobs
  自己的心跳要等 leases.step 之後的 jetjobs.step 才蓋（同輪剛授予的租約就是這樣被誤判）。
  所以有效心跳年齡＝（now－heartbeat_at）－上一輪主迴圈耗時（serve 量到後經
  note_prev_loop_s 記下；沒接上主迴圈的呼叫端為 0），超過 lease_heartbeat_s 才判 lost。
  真停住的持有者：下一輪起上一輪耗時回到正常值、年齡照常累積，一樣判 lost（慢只延一輪）。
  本檔另一處 lost（_recover：換版後核已被占用）不是心跳逾時，不適用這條扣法。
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
GROUP_RE = re.compile(r"^[A-Za-z0-9._/-]{1,64}$")   # 群組：不透明字串（呼叫端自己定義的標籤），排隊器只照字串比先後

# 排隊器自己的工作對應的優先序（沒列到的當 selftest）
KIND_PRIO = {"selftest": 1, "recheck": 1, "point": 1, "probe": 1, "pretry": 1, "adhoc": 1,
             "nightly": 3, "baseline": 3, "loopprobe": 3, "bgextra": 3,
             "cycle": 0, "cycle_subset": 0}       # TOOL-STAGING-CYCLE：staging 的全量與子集是 urgent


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


def _group(args: Dict[str, Any]) -> Optional[str]:
    """群組欄位（group／內部 grp）：去空白後空的當沒有；格式不合回錯誤。"""
    v = args.get("group", args.get("grp"))
    if v is None:
        return None
    if not isinstance(v, str):
        raise LeaseError("group 必須是字串")
    v = v.strip()
    if not v:
        return None
    if not GROUP_RE.match(v):
        raise LeaseError("group 格式不對（英數字與 . _ / -，64 字內）")
    return v


def _row_group(row) -> Optional[str]:
    try:
        return row["grp"] if "grp" in row.keys() else None
    except Exception:
        return None


def _group_times(con) -> Dict[str, float]:
    """群組 → 第一次出現時間（整張表一次載入）。舊庫沒這張表就當空的（排序退回送出時間）。"""
    try:
        return {r[0]: float(r[1]) for r in con.execute("SELECT grp, first_seen_at FROM lease_groups")}
    except Exception:
        return {}


def _sort_key(row, now, aging_s, groups: Dict[str, float]):
    """等待佇列排序：有效優先序 → 群組開工時間 → 送出時間 → id。
    沒有群組的單，群組時間＝自己送出時間（與舊 FIFO 相同）。"""
    g = _row_group(row)
    first = groups.get(g, float(row["requested_at"])) if g else float(row["requested_at"])
    return (_eff_prio(row, now, aging_s), first, float(row["requested_at"]), int(row["id"]))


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
    grp = _group(args)
    token = _token(args)
    if token:                              # 同一個憑證只建一張：重送不會多出一張
        row = con.execute("SELECT id, status FROM leases WHERE client_token=?", (token,)).fetchone()
        if row is not None:
            return {"id": row["id"], "status": row["status"]}
    if grp:                                # 群組開工時間：第一次出現才記，之後同群組不再改（重啟後還在資料庫裡）
        try:
            con.execute("INSERT OR IGNORE INTO lease_groups(grp, first_seen_at) VALUES(?,?)", (grp, now))
        except Exception:
            pass
    cur = con.execute("INSERT INTO leases(owner,units,est_s,max_s,prio,note,grp,status,requested_at,client_token,whole) "
                      "VALUES(?,?,?,?,?,?,?,'waiting',?,?,?)", (owner, units, est, mx, PRIOS[prio], note, grp, now, token, whole))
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
    d["group"] = _row_group(row)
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


def _heartbeat_lost(now: float, hb: float, limit_s, prev_loop_s: float) -> bool:
    """心跳逾時判法見檔頭：扣掉上一輪主迴圈耗時後超過 limit_s 才算逾時（limit_s 為 0＝不看心跳）。"""
    return bool(limit_s) and now - hb - (prev_loop_s or 0.0) > limit_s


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
        self.hold_prio: Optional[int] = None      # 排程器背景整輪升到 normal 時設（優先序數字）：不比它高的新租約先不授予
        self.reserved_id: Optional[int] = None    # 預約頭租約 id（同時只圈一張）
        self.reserved_cores: List[int] = []       # 圈住的執行緒清單（whole／實體模式是整顆實體核的全部執行緒）
        self.reserved_since: Optional[float] = None
        self.reserved_predicted: Optional[float] = None   # 照預估結束算這組全部空出來的時間（只用來挑組與取樣對照）
        self._recovered = False
        self.prev_loop_s = 0.0      # 上一輪主迴圈耗時（秒）：判 lost 時扣掉，見檔頭；serve 每輪量了餵進來

    def note_prev_loop_s(self, dt: float) -> None:
        """serve 量到剛跑完那一輪主迴圈的耗時後記下（下一輪判心跳逾時時扣掉，見檔頭）。"""
        self.prev_loop_s = max(0.0, float(dt))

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
            elif _heartbeat_lost(now, hb, cfg.lease_heartbeat_s, self.prev_loop_s):
                reason = f"{cfg.lease_heartbeat_s} 秒沒心跳"
                if self.prev_loop_s:
                    reason += f"（已扣上一輪主迴圈 {self.prev_loop_s:.0f} 秒）"
                _end(con, lid, "lost", now, reason)
                self._drop(lid)
                self._finalize(lid)
        # 2. 配核：照有效優先序、送出時間。
        #    預約模式（limits.lease_reservation）：第一張配不到核的租約圈下一組具體執行緒／實體核，
        #    圈外照派、圈內不放新工作，圈滿空出就原樣給它。舊模式：後面的小單符合回填條件
        #    （預估結束早於大單預計開始、或授予後仍空得出大單要的單位、且大單等候未超過上限）就照派。
        self.block_prio = None
        waiting = list(con.execute("SELECT * FROM leases WHERE status='waiting'"))
        _groups = _group_times(con)
        waiting.sort(key=lambda r: _sort_key(r, now, cfg.lease_aging_s, _groups))
        unified = getattr(cfg, "background_unified", True)
        seg = "main" if (cfg.background and not unified) else None
        total = self.s.pool.capacity(seg) if self._thread_mode() else (
            len(s.pool.segment_units(seg)) if hasattr(s.pool, "segment_units") else len(s.pool.all))

        def grant(r, cores):
            mx = min(r["max_s"], cfg.lease_max_s)
            con.execute("UPDATE leases SET status='granted', cores=?, granted_at=?, deadline=?, heartbeat_at=? WHERE id=?",
                        (",".join(map(str, cores)), now, now + mx, now, r["id"]))
            self.held[r["id"]] = cores
            self.whole[r["id"]] = int(r["whole"] or 0)

        if getattr(cfg, "lease_reservation", True):
            self._grant_reserved(waiting, seg, now, grant)
        else:
            self._grant_backfill(waiting, seg, total, now, grant)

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

    def _take(self, r, seg, ignore_reserved: bool = False) -> List[int]:
        """照租約語意拿核：執行緒模式拿 units 條執行緒（whole＝整顆獨佔）；實體模式照舊拿 units 顆實體核。
        預約圈擋同級與更低優先序的工作：這張的優先序傳進配核；ignore_reserved 只給預約頭本人 fallback 時用。"""
        prio = _eff_prio(r, self.s.clock(), getattr(self.s.cfg, "lease_aging_s", 0))
        if self._thread_mode():
            return self.s._acquire_threads(int(r["units"]), bool(r["whole"]), seg, prio=prio,
                                           ignore_reserved=ignore_reserved)
        return self.s._acquire(int(r["units"]), None, seg, prio=prio, ignore_reserved=ignore_reserved)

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

    def _unit_limit(self, r, seg) -> int:
        """這張單要的單位上限：執行緒模式看執行緒數（whole 看實體核數），實體模式看實體核數。"""
        if self._thread_mode() and not r["whole"]:
            return self.s.pool.capacity(seg)
        p = self.s.pool
        return len(p.segment_units(seg)) if hasattr(p, "segment_units") else len(p.all)

    def _clear_reserved(self) -> None:
        self.reserved_id = None
        self.reserved_cores = []
        self.reserved_since = None
        self.reserved_predicted = None
        try:
            self.s.pool.set_reserved([])
        except Exception:
            pass

    def _free_at_map(self, now) -> Dict[int, float]:
        """每條執行緒預估空出來的時間：租約照 granted_at＋est_s、排程器自己的工作照 started_at＋timeout_s。
        只用來挑預約圈哪組，估錯只影響效率。"""
        out: Dict[int, float] = {}
        con = self.s.con
        try:
            for r in con.execute("SELECT cores, started_at, timeout_s FROM runs WHERE status='running'"):
                end = float(r["started_at"] or now) + float(r["timeout_s"] or 0)
                for x in (r["cores"] or "").split(","):
                    if x.strip():
                        out[int(x)] = end
        except Exception:
            pass
        if self.held:
            q = "SELECT granted_at, est_s, cores FROM leases WHERE id IN (%s)" % ",".join("?" * len(self.held))
            for r in con.execute(q, tuple(self.held)):
                if r["granted_at"]:
                    end = float(r["granted_at"]) + float(r["est_s"])
                    for x in (r["cores"] or "").split(","):
                        if x.strip():
                            out[int(x)] = end
        return out

    def _make_reservation(self, r, seg, now) -> None:
        """給排頭租約 r 圈一組：照預估空出時間挑「最早能全部空出來」的那組（同時間先留原來圈的、再編號小）。"""
        p = self.s.pool
        free_at = self._free_at_map(now)
        prev = set(self.reserved_cores)

        def at(t):
            return max(now, free_at.get(int(t), now)) if int(t) in p.busy else now

        if r["whole"] or not self._thread_mode():
            units = list(p.segment_units(seg)) if hasattr(p, "segment_units") else [(c,) for c in p._segment(seg)]
            ranked = sorted(units, key=lambda u: (max(at(t) for t in u), 0 if set(u) & prev else 1, u[0]))
            chosen = ranked[:int(r["units"])]
            cores = [t for u in chosen for t in u]
        else:
            threads = [t for u in p.segment_units(seg) for t in u] if hasattr(p, "segment_units") else list(p._segment(seg))
            ranked = sorted(threads, key=lambda t: (at(t), 0 if t in prev else 1, t))
            cores = ranked[:int(r["units"])]
        if self.reserved_id != r["id"]:
            self.reserved_since = now
        self.reserved_id = r["id"]
        self.reserved_cores = list(cores)
        self.reserved_predicted = max([at(t) for t in cores], default=now)
        p.set_reserved(self.reserved_cores, _eff_prio(r, now, getattr(self.s.cfg, "lease_aging_s", 0)))

    def _reserve_blocks(self, r, seg, now) -> bool:
        """已放行自測的保留核：普通／背景租約拿完核後剩下的空核少於保留數就先不派。
        緊急與自測優先序的租約照常先配（它們本來就排在自測前面或同級）。
        呼叫時機：核已拿下之後判（剩下的空核數才是關鍵），與合入前的 grant_checked 同一判法。"""
        reserve = getattr(self.s, "_selftest_reserve_units", None)
        units = reserve() if callable(reserve) else 0
        if not units:
            return False
        if _eff_prio(r, now, self.s.cfg.lease_aging_s) <= PRIOS["selftest"]:
            return False
        return self.s.pool.free_count(seg) < units

    def _put_back(self, r, cores) -> None:
        """把剛拿下、又因保留核判定要還回去的核放回池子（照租約語意）。"""
        self.held[r["id"]] = cores
        self.whole[r["id"]] = int(r["whole"] or 0)
        self._drop(r["id"])

    def _take_checked(self, r, seg, now, ignore_reserved: bool = False):
        """拿核＋自測保留核守門：被擋回 []（這輪不授予，核已還回）。"""
        cores = self._take(r, seg, ignore_reserved=ignore_reserved)
        if cores and self._reserve_blocks(r, seg, now):
            self._put_back(r, cores)
            return []
        return cores

    def _grant_reserved(self, waiting, seg, now, grant) -> None:
        cfg = self.s.cfg
        con = self.s.con
        aging = cfg.lease_aging_s
        # 背景整輪升 normal（hold）時：優先序不比它高的租約先不授予；它的預約（若有）讓給整輪，先撤圈
        eff_of = {r["id"]: _eff_prio(r, now, aging) for r in waiting}
        _groups = _group_times(con)
        key_of = {r["id"]: _sort_key(r, now, aging, _groups) for r in waiting}
        if self.reserved_id is not None:
            owner = next((r for r in waiting if r["id"] == self.reserved_id), None)
            if owner is None:
                self._clear_reserved()
            elif self.hold_prio is not None and eff_of[owner["id"]] >= self.hold_prio:
                self._clear_reserved()
            elif not self.reserved_cores or not set(self.reserved_cores) <= set(self.s.pool.all):
                self._clear_reserved()
        if self.reserved_id is not None:
            self.s.pool.set_reserved(self.reserved_cores, eff_of.get(self.reserved_id))
        else:
            self.s.pool.set_reserved([])
        granted = set()
        cancelled = set()
        for r in waiting:
            if int(r["units"]) > self._unit_limit(r, seg):
                lim = self._unit_limit(r, seg)
                _end(con, r["id"], "cancelled", now, f"要 {r['units']} 顆，池裡只有 {lim} 顆，永遠配不到")
                cancelled.add(r["id"])
                if self.reserved_id == r["id"]:
                    self._clear_reserved()
                continue
            if self.hold_prio is not None and eff_of[r["id"]] >= self.hold_prio:
                continue                      # 背景整輪（normal）等核期間，先不授予同級以下的租約
            if r["id"] == self.reserved_id:
                cores = self.s.pool.take_exact(self.reserved_cores)
                if not cores:
                    cores = self._take_checked(r, seg, now, ignore_reserved=True)   # 別的核先空出來時不必死等圈內那組（預約頭本人）
                elif self._reserve_blocks(r, seg, now):
                    self._put_back(r, cores)   # 圈給它的核先不吃保留核：還回去，預約留著下輪再試
                    cores = []
                if cores:
                    self._clear_reserved()
                    grant(r, cores)
                    granted.add(r["id"])
                continue
            cores = self._take_checked(r, seg, now)         # 配核跳過圈內的執行緒，圈外照派
            if cores:
                grant(r, cores)
                granted.add(r["id"])
                continue
            if self.reserved_id is None:
                self._make_reservation(r, seg, now)   # 第一張配不到核的：當場圈給它
        remaining = [r for r in waiting if r["id"] not in granted and r["id"] not in cancelled]
        eligible = [r for r in remaining if self.hold_prio is None or eff_of[r["id"]] < self.hold_prio]
        if self.reserved_id is not None:
            owner = next((r for r in remaining if r["id"] == self.reserved_id), None)
            if owner is None:
                self._clear_reserved()
            else:
                # 排序排在預約頭前面的那張才是新排頭：優先序嚴格更高、或同優先序但群組開工更早
                head = eligible[0] if eligible else None   # eligible 照新排序的佇列順序保留
                if head is not None and key_of[head["id"]] < key_of[owner["id"]]:
                    self._make_reservation(head, seg, now)
        if eligible and self.reserved_id is None:
            self._make_reservation(eligible[0], seg, now)
        if remaining:
            self.block_prio = eff_of[remaining[0]["id"]]

    def _grant_backfill(self, waiting, seg, total, now, grant) -> None:
        """舊回填路徑（lease_reservation=false）：排頭配不到核時，不拖晚它的後單照派。"""
        cfg = self.s.cfg
        con = self.s.con
        # 舊路徑不帶預約圈：確保先前模式留下的圈不擋路
        if self.reserved_id is not None:
            self._clear_reserved()
        head = None
        shadow = None
        for r in waiting:
            if r["units"] > total:
                _end(con, r["id"], "cancelled", now, f"要 {r['units']} 顆，池裡只有 {total} 顆，永遠配不到")
                continue
            if self.hold_prio is not None and _eff_prio(r, now, cfg.lease_aging_s) >= self.hold_prio:
                if head is None:
                    head = r
                    self.block_prio = _eff_prio(r, now, cfg.lease_aging_s)
                    shadow = self._shadow_time(head, seg, now)
                continue
            if head is None:
                cores = self._take_checked(r, seg, now)
                if cores:
                    grant(r, cores)
                    continue
                head = r
                self.block_prio = _eff_prio(r, now, cfg.lease_aging_s)
                shadow = self._shadow_time(head, seg, now)
                continue
            if not self._backfill_ok(r, head, shadow, seg, now):
                continue
            cores = self._take_checked(r, seg, now)
            if cores:
                grant(r, cores)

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

    def blocks(self, kind: str, prio: Optional[int] = None) -> bool:
        """排隊器自己的新工作要不要讓：有更優先的租約在排頭等核。prio 給定時用它（背景整輪升 normal 時傳 2）。"""
        mine = KIND_PRIO.get(kind, 1) if prio is None else prio
        return self.block_prio is not None and self.block_prio < mine

    def info(self) -> Dict[str, Any]:
        reserved = None
        if self.reserved_id is not None:
            grp = None
            try:
                _r = self.s.con.execute("SELECT grp FROM leases WHERE id=?", (self.reserved_id,)).fetchone()
                grp = _r[0] if _r else None
            except Exception:
                pass
            reserved = {"id": self.reserved_id, "cores": list(self.reserved_cores),
                        "since": self.reserved_since, "predicted": self.reserved_predicted, "group": grp}
        return {"held": {str(k): v for k, v in self.held.items()},
                "block_prio": PRIO_NAMES.get(self.block_prio) if self.block_prio is not None else None,
                "hold_prio": PRIO_NAMES.get(self.hold_prio) if self.hold_prio is not None else None,
                "reserved": reserved}
