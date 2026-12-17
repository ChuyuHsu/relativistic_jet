"""磁碟額度與自動清理（設定 disk.quota_mb 才開）。

碟不只給排隊器用，所以水位不看整顆碟剩多少，改看「本專案用了多少」：
  · 用量＝disk.measure_paths 各路徑 du 的總和（背景執行緒量，不卡主迴圈）。
  · 用量超過 quota_mb，或整顆碟剩不到 floor_free_mb，就算資源不足（不開新工作）。
清理（每 sweep_s 秒一輪，背景執行緒做）：
  1. 排隊器自己 wt 底下、沒有工作在用的 worktree 一律清（沒有主人的殘留）。
  2. disk.idle_globs 符合的目錄（例：別處 worktree 的 game/.godot 匯入快取），閒置超過 idle_age_s 一律清。
  3. 還超過 target（quota 的 target_ratio）就從最舊的閒置目錄開始清，直到降到 target 以下；
     這一步只清閒置超過 min_age_s 的。
「在用」的判斷（任何一條成立就不動）：
  · 資料庫裡 queued／running 的工作的 workdir，或排隊器記得的執行中工作目錄；
  · extra_protected_paths 快照裡的路徑（主行程算好放進來，例如還不能清的測試單 log）——
    背景清理只讀這份快照，不在背景執行緒查資料庫；
  · 有活行程的 cwd 在目錄底下，或指令列提到目錄路徑；
  · 目錄裡最新的修改時間在 min_age_s 內（剛建、正在寫）。
"""
import glob
import logging
import os
import shutil
import subprocess
import threading
import time
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

log = logging.getLogger("jet.disk")


def du_mb(path: str, timeout_s: float = 600) -> int:
    """path 用了多少 MB（不跨檔案系統）；路徑不在回 0。"""
    if not os.path.exists(path):
        return 0
    try:
        out = subprocess.run(["du", "-sxm", path], capture_output=True, text=True, timeout=timeout_s).stdout
        return int(out.split()[0])
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return _walk_mb(path)


def _walk_mb(path: str) -> int:
    n = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try:
                n += os.lstat(os.path.join(root, f)).st_blocks * 512
            except OSError:
                pass
    return n >> 20


def newest_mtime(path: str, depth: int = 2) -> float:
    """目錄本身與往下 depth 層裡最新的修改時間（不走完整棵，夠判斷有沒有人剛動過）。"""
    try:
        best = os.lstat(path).st_mtime
    except OSError:
        return 0.0
    level = [path]
    for _ in range(depth):
        nxt = []
        for d in level:
            try:
                with os.scandir(d) as it:
                    for e in it:
                        try:
                            st = e.stat(follow_symlinks=False)
                        except OSError:
                            continue
                        best = max(best, st.st_mtime)
                        if e.is_dir(follow_symlinks=False):
                            nxt.append(e.path)
            except OSError:
                continue
        level = nxt
    return best


def live_process_paths(proc: str = "/proc") -> List[str]:
    """所有活行程的 cwd 與指令列（字串清單），給「有沒有人在用」比對。"""
    out = []
    try:
        pids = [p for p in os.listdir(proc) if p.isdigit()]
    except OSError:
        return out
    for p in pids:
        try:
            out.append(os.readlink(os.path.join(proc, p, "cwd")))
        except OSError:
            pass
        try:
            with open(os.path.join(proc, p, "cmdline"), "rb") as f:
                out.append(f.read().replace(b"\0", b" ").decode("utf-8", "replace"))
        except OSError:
            pass
    return out


def _mentions(s: str, p: str) -> bool:
    """s（cwd 或指令列）是不是指到 p 或 p 底下。"""
    i = s.find(p)
    while i >= 0:
        j = i + len(p)
        if (i == 0 or s[i - 1] in " =\"'") and (j == len(s) or s[j] in (os.sep, " ", "\"", "'")):
            return True
        i = s.find(p, i + 1)
    return False


def _in_use_by_procs(path: str, procs: Iterable[str]) -> bool:
    p = os.path.realpath(path).rstrip(os.sep)
    return any(_mentions(s, p) for s in procs)


class DiskGuard:
    def __init__(self, cfg, wt_root: str, clock: Callable[[], float] = time.time,
                 procs: Callable[[], List[str]] = live_process_paths, du: Callable[[str], int] = du_mb,
                 free_mb: Optional[Callable[[str], Optional[int]]] = None):
        self.cfg = cfg
        self.wt_root = os.path.abspath(wt_root)
        self.clock = clock
        self._procs = procs
        self._du = du
        self._free = free_mb or _disk_free_mb
        self.usage_mb: Optional[int] = None        # 上一輪量到的專案用量
        self.free_mb: Optional[int] = None
        self.last_sweep = 0.0
        self.last_freed_mb = 0
        self.last_removed: List[str] = []
        self.total_removed = 0
        self.last_error = ""
        self.extra_protected_paths: List[str] = []   # 主行程每輪更新的保護快照（路徑清單）；背景清理只讀不算
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    # ---------- 設定 ----------
    @property
    def quota_mb(self) -> int:
        return int(self.cfg.disk_quota_mb or 0)

    @property
    def enabled(self) -> bool:
        return self.quota_mb > 0

    def measure_paths(self) -> List[str]:
        out: List[str] = []
        for g in self.cfg.disk_measure_paths or [self.wt_root]:
            g = os.path.expanduser(g)
            for p in (sorted(glob.glob(g)) if glob.has_magic(g) else [g]):
                p = os.path.abspath(p)
                if p not in out:
                    out.append(p)
        return [p for p in out if not any(p.startswith(q + os.sep) for q in out)]   # 子路徑不重複算

    # ---------- 水位 ----------
    def why_low(self, path: str = "") -> Optional[str]:
        """資源不足回原因，正常回 None。用的是上一輪量到的值（不在主迴圈現量）。"""
        if not self.enabled:
            return None
        free = self._free(path or self.wt_root)
        if free is not None and self.cfg.disk_floor_free_mb and free < self.cfg.disk_floor_free_mb:
            return f"整顆碟只剩 {free} MB，低於保底 {self.cfg.disk_floor_free_mb} MB"
        u = self.usage_mb
        if u is not None and u > self.quota_mb:
            return f"專案用量 {u} MB，超過額度 {self.quota_mb} MB（清理中）"
        return None

    def info(self) -> Dict:
        return {"enabled": self.enabled, "quota_mb": self.quota_mb, "usage_mb": self.usage_mb, "free_mb": self.free_mb,
                "last_sweep": self.last_sweep, "last_freed_mb": self.last_freed_mb,
                "last_removed": self.last_removed[-20:], "total_removed": self.total_removed, "error": self.last_error,
                "running": bool(self._thread and self._thread.is_alive())}

    # ---------- 主迴圈呼叫 ----------
    def step(self, protected: Iterable[str], force: bool = False, wait: bool = False) -> None:
        """到時間就丟一輪清理到背景。protected＝主迴圈看到、還在用的工作目錄（在主執行緒算好傳進來）。"""
        if not self.enabled:
            return
        if self._thread and self._thread.is_alive():
            return
        if not force and self.clock() - self.last_sweep < self.cfg.disk_sweep_s:
            return
        self.last_sweep = self.clock()
        prot = {os.path.realpath(p) for p in protected if p}
        self._thread = threading.Thread(target=self._safe_sweep, args=(prot,), name="jet-disk", daemon=True)
        self._thread.start()
        if wait:
            self._thread.join()

    def _safe_sweep(self, prot: Set[str]) -> None:
        try:
            self.sweep(prot)
            self.last_error = ""
        except Exception as e:                        # 清理出錯不能拖垮排隊器
            log.exception("磁碟清理出錯")
            self.last_error = f"{type(e).__name__}: {str(e)[:200]}"

    # ---------- 清理本體 ----------
    def candidates(self) -> List[Tuple[str, str]]:
        """(種類, 路徑)：wt＝排隊器 worktree 底下的目錄；idle＝idle_globs 符合的目錄。"""
        out: List[Tuple[str, str]] = []
        if os.path.isdir(self.wt_root):
            for d in sorted(os.listdir(self.wt_root)):
                p = os.path.join(self.wt_root, d)
                if os.path.isdir(p) and not os.path.islink(p):
                    out.append(("wt", p))
        seen = {p for _, p in out}
        for g in self.cfg.disk_idle_globs or []:
            for p in sorted(glob.glob(os.path.expanduser(g))):
                p = os.path.abspath(p)
                if p in seen or not os.path.isdir(p) or os.path.islink(p):
                    continue
                if p.startswith(self.wt_root + os.sep):        # 排隊器自己的 worktree 底下：整份當 wt 處理
                    continue
                if self._excluded(p) or not self._marked(p):
                    continue
                seen.add(p)
                out.append(("idle", p))
        return out

    def _owner(self, p: str) -> str:
        for _ in range(self.cfg.disk_idle_owner_up):
            p = os.path.dirname(p)
        return p

    def _excluded(self, p: str) -> bool:
        rp = os.path.realpath(p)
        for e in getattr(self.cfg, "disk_idle_exclude", None) or []:
            e = os.path.realpath(os.path.expanduser(e))
            if rp == e or rp.startswith(e + os.sep):
                return True
        return False

    def _marked(self, p: str) -> bool:
        """主人目錄裡要有全部標記檔（確認是本專案的檢出），才准清；沒設標記不擋。"""
        owner = self._owner(p)
        return all(os.path.exists(os.path.join(owner, m)) for m in (getattr(self.cfg, "disk_idle_marker", None) or []))

    def _protected(self, path: str, prot: Set[str], procs: List[str]) -> bool:
        rp = os.path.realpath(path)
        for q in prot:
            if q == rp or q.startswith(rp + os.sep) or rp.startswith(q + os.sep):
                return True
        up = self.cfg.disk_idle_owner_up if not rp.startswith(self.wt_root + os.sep) else 0
        for _ in range(up + 1):
            if _in_use_by_procs(rp, procs):
                return True
            rp = os.path.dirname(rp)
        return False

    def sweep(self, prot: Set[str]) -> List[str]:
        now = self.clock()
        cfg = self.cfg
        prot = set(prot) | {os.path.realpath(p) for p in (self.extra_protected_paths or []) if p}
        procs = self._procs()
        removed: List[str] = []
        freed = 0
        idle: List[Tuple[float, str, str]] = []     # (最新修改時間, 種類, 路徑)
        for kind, p in self.candidates():
            if self._protected(p, prot, procs):
                continue
            mt = newest_mtime(p)
            age = now - mt
            if age < cfg.disk_min_age_s:
                continue
            if kind == "wt" or age >= cfg.disk_idle_age_s:
                freed += self._remove(kind, p)
                removed.append(p)
            else:
                idle.append((mt, kind, p))
        usage = sum(self._du(p) for p in self.measure_paths())
        target = int(self.quota_mb * cfg.disk_target_ratio)
        for _mt, kind, p in sorted(idle):            # 最舊的先清
            if usage <= target:
                break
            if self._protected(p, prot, self._procs()):   # 量用量要時間，清之前再確認一次沒人用
                continue
            sz = self._remove(kind, p)
            freed += sz
            usage = max(0, usage - sz)
            removed.append(p)
        with self._lock:
            self.usage_mb = usage
            self.free_mb = self._free(self.wt_root)
            self.last_freed_mb = freed
            self.last_removed = removed
            self.total_removed += len(removed)
        if removed:
            log.info("磁碟清理：清掉 %d 個目錄、約 %d MB；專案用量 %d MB／額度 %d MB",
                     len(removed), freed, usage, self.quota_mb)
        return removed

    def _remove(self, kind: str, path: str) -> int:
        sz = self._du(path)
        if kind == "wt":
            rm = getattr(self, "remove_worktree", None)
            if rm:
                try:
                    rm(path)
                except Exception:
                    log.exception("git worktree remove 失敗：%s", path)
        if os.path.exists(path):
            shutil.rmtree(path, ignore_errors=True)
        log.info("磁碟清理：清掉 %s（%s，約 %d MB）", path, kind, sz)
        return sz


def _disk_free_mb(path: str) -> Optional[int]:
    try:
        return shutil.disk_usage(path).free >> 20
    except OSError:
        return None
