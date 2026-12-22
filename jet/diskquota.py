"""磁碟額度與自動清理（設定 disk.quota_mb 才開）。

碟不只給排隊器用，所以水位不看整顆碟剩多少，改看「本專案用了多少」：
  · 用量＝disk.measure_paths 各路徑 du 的總和（背景執行緒量，不卡主迴圈）。
  · 用量超過 quota_mb，或整顆碟剩不到 floor_free_mb，就算資源不足（不開新工作）。
清理（每 sweep_s 秒一輪，背景執行緒做）：
  1. 排隊器自己 wt 底下、沒有工作在用的 worktree 一律清（沒有主人的殘留）。
  2. disk.idle_globs 符合的目錄（例：別處 worktree 的 game/.godot 匯入快取），閒置超過 idle_age_s 一律清。
  3. 還超過 target（quota 的 target_ratio）就從最舊的閒置目錄開始清，直到降到 target 以下；
     這一步只清閒置超過 min_age_s 的。
  4. 第二階段：快取清完還是超過 quota，就整棵刪 disk.worktree_globs 裡完全閒置的 worktree
     （不在租約／排隊工作、沒有活行程指到、超過 worktree_min_age_seconds 沒有檔案改動、
     git status 乾淨、目前分支沒有未推上遠端的提交），從最舊的刪起，刪到 quota×
     worktree_target_ratio（預設 95%，開發機設定改 85%）就停；刪不掉的（含原因、分支、
     大小）留在名單上印出來。「沒推」有兩種豁免：排隊器自己產的提交（狀態檔裡記著的
     sha，或用排隊器身分建立的提交）全部未推時不算擋；`git cherry` 對遠端版本全 `-`
     （內容已在遠端）也算已推。其餘四條照舊。刪之前目錄若已不在（例如被外部每日腳本
     刪了），當成已清、不報錯。
清不下去要叫：超額又有排隊單、等超過 blocked_after_seconds 還不派新單，note_blocked 回
``blocked: disk``（用量／額度／等了幾分鐘／刪不掉名單），恢復時自動清掉；看板在
``/api/workflow`` 頂端把持續超過 20 分鐘的 blocked（任一原因）顯示成一行紅字。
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

from .gitops import _IDENT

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


def newest_mtime_full(path: str) -> float:
    """整棵目錄樹最新的修改時間（第二階段判「多久沒檔案改動」用，不走深度上限）。"""
    best = 0.0
    for root, dirs, files in os.walk(path):
        for p in [root] + [os.path.join(root, n) for n in dirs + files]:
            try:
                best = max(best, os.lstat(p).st_mtime)
            except OSError:
                pass
    return best


def _run_git(argv: List[str]) -> Tuple[int, str]:
    """跑 git 指令回 (rc, 輸出)；跑不起來回 (-1, "")，不往上丟。"""
    try:
        r = subprocess.run(argv, capture_output=True, text=True, timeout=120)
        return r.returncode, (r.stdout or "") + ("" if r.returncode == 0 else (r.stderr or ""))
    except (OSError, subprocess.SubprocessError):
        return -1, ""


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
                 free_mb: Optional[Callable[[str], Optional[int]]] = None,
                 git_run: Optional[Callable[[List[str]], Tuple[int, str]]] = None):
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
        self._git_run = git_run or _run_git
        self.undeletable_worktrees: List[Dict] = []  # 第二階段刪不掉的 worktree（path＋原因），每輪 sweep 重算
        self.last_worktree_removed: List[str] = []   # 上一輪第二階段整棵刪掉的 worktree
        self.over_quota_since: Optional[float] = None   # 量到的用量第一次超過額度的時間（blocked 計時用）
        self.blocked_info: Optional[Dict] = None     # 目前 blocked: disk 資訊（沒有就 None）
        self._pending_since: Optional[float] = None  # 超額期間第一次看到有排隊單的時間
        self.extra_protected_paths: List[str] = []   # 主行程每輪更新的保護快照（路徑清單）；背景清理只讀不算
        self.own_shas: Set[str] = set()              # 主行程每輪從狀態檔快照進來的「排隊器自己產的提交」sha（第二階段第 1 類用）；背景清理只讀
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
                "blocked": self.blocked_info,
                "undeletable_worktrees": self.undeletable_worktrees[-50:],
                "last_worktree_removed": self.last_worktree_removed[-20:],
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

    def _excluded(self, p: str, attr: str = "disk_idle_exclude") -> bool:
        rp = os.path.realpath(p)
        for e in getattr(self.cfg, attr, None) or []:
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

    # ---------- 第二階段：整棵刪閒置 worktree（快取清完還超額才跑）----------
    def _git(self, path: str, *args: str) -> Tuple[int, str]:
        return self._git_run(["git", "-C", path] + list(args))

    def _worktree_candidates(self) -> List[str]:
        """worktree_globs 符合的目錄：在 measure_paths 底下（刪了才降得到用量）、不在 self.wt_root（那是第一階段的地盤）、不在排除清單。"""
        measured = self.measure_paths()
        out: List[str] = []
        seen: Set[str] = set()
        for g in getattr(self.cfg, "disk_worktree_globs", None) or []:
            for p in sorted(glob.glob(os.path.expanduser(str(g)))):
                p = os.path.abspath(p)
                if p in seen or not os.path.isdir(p) or os.path.islink(p):
                    continue
                if p == self.wt_root or p.startswith(self.wt_root + os.sep):
                    continue
                if measured and not any(p == m or p.startswith(m + os.sep) for m in measured):
                    continue
                if self._excluded(p) or self._excluded(p, "disk_worktree_exclude"):
                    continue
                seen.add(p)
                out.append(p)
        return out

    def _cherry_all_minus(self, p: str, ref: str) -> bool:
        """git cherry 對 ref 全 `-`（內容已在遠端，只是 hash 不同）才回 True。"""
        if not ref:
            return False
        rc, out = self._git(p, "cherry", ref, "HEAD")
        lines = [ln for ln in out.splitlines() if ln.strip()]
        return rc == 0 and bool(lines) and all(ln.startswith("-") for ln in lines)

    def _all_own_commits(self, p: str, shas: List[str]) -> bool:
        """未推的提交是不是全部排隊器自己產的（第 1 類）：sha 在主行程快照的 own_shas 裡，
        或作者＋提交者都是排隊器建立提交的身分（gitops._IDENT，壓合／重產／文件提交都用它）。
        不看提交訊息。有一顆不是自己產的就回 False。"""
        if not shas:
            return False
        own = getattr(self, "own_shas", None) or set()
        todo = [s for s in shas if s not in own]
        if not todo:
            return True
        jet_id = (_IDENT.get("GIT_AUTHOR_NAME", ""), _IDENT.get("GIT_AUTHOR_EMAIL", ""),
                  _IDENT.get("GIT_COMMITTER_NAME", ""), _IDENT.get("GIT_COMMITTER_EMAIL", ""))
        rc, out = self._git(p, "log", "--no-walk", "--format=%H|%an|%ae|%cn|%ce", *todo)
        ident: Dict[str, Tuple[str, str, str, str]] = {}
        if rc == 0:
            for ln in out.splitlines():
                parts = ln.split("|")
                if len(parts) == 5:
                    ident[parts[0]] = (parts[1], parts[2], parts[3], parts[4])
        return all(ident.get(s) == jet_id for s in todo)

    def _rev_list(self, p: str, *args: str) -> Optional[List[str]]:
        rc, out = self._git(p, "rev-list", *args)
        if rc != 0:
            return None
        return [ln.strip() for ln in out.splitlines() if ln.strip()]

    def _git_detail(self, p: str) -> Dict:
        """git 狀態一次查清：is_git／dirty_n／branch／head／ref／unpushed_shas／pushed_ok／reason。
        pushed_ok＝已推（或第 1、2 類豁免）；reason 是沒過的唯一原因（dirty 優先，其餘照舊順序）。"""
        d: Dict = {"is_git": False, "dirty_n": 0, "branch": "", "head": "", "ref": "",
                   "unpushed_shas": [], "pushed_ok": False, "reason": None}
        rc, out = self._git(p, "rev-parse", "--is-inside-work-tree")
        if rc != 0 or out.strip() != "true":
            d["reason"] = "不是 git 工作樹，無法確認狀態乾淨"
            return d
        d["is_git"] = True
        rc, out = self._git(p, "status", "--porcelain")
        if rc != 0:
            d["reason"] = "git status 查不到，無法確認乾淨"
            return d
        d["dirty_n"] = len([ln for ln in out.splitlines() if ln.strip()])
        rc, branch = self._git(p, "symbolic-ref", "--short", "-q", "HEAD")
        d["branch"] = branch.strip() if rc == 0 else ""
        rc, head = self._git(p, "rev-parse", "HEAD")
        d["head"] = head.strip() if rc == 0 else ""
        if d["dirty_n"]:
            d["reason"] = "git status 不乾淨（有未提交改動）"
            return d
        remote = str(getattr(self.cfg, "disk_worktree_remote", "origin") or "origin")
        branch = d["branch"]
        if branch:
            ref = ""
            rc1, up = self._git(p, "rev-parse", "--abbrev-ref", "@{upstream}")
            if rc1 == 0 and up.strip():
                ref = up.strip()
            else:
                cand = f"{remote}/{branch}"
                rc2, _x = self._git(p, "show-ref", "--verify", "-q", f"refs/remotes/{cand}")
                if rc2 == 0:
                    ref = cand
            d["ref"] = ref
            if ref:
                shas = self._rev_list(p, f"{ref}..HEAD")
                if shas is None:
                    d["reason"] = "查不到未推提交數，無法確認已推上遠端"
                    return d
                d["unpushed_shas"] = shas
                if not shas:
                    d["pushed_ok"] = True
                elif self._all_own_commits(p, shas):
                    d["pushed_ok"] = True            # 第 1 類：排隊器自己的提交
                elif self._cherry_all_minus(p, ref):
                    d["pushed_ok"] = True            # 第 2 類：內容已在遠端
                else:
                    d["reason"] = f"分支 {branch} 有 {len(shas)} 個提交未推上遠端"
                return d
            # 分支沒有遠端版本：看「不在任何遠端上」的提交，全部第 1 類或 cherry 對主線全 `-` 才豁免
            shas = self._rev_list(p, "HEAD", "--not", "--remotes")
            if shas is None:
                d["reason"] = f"分支 {branch} 沒有遠端對應，無法確認已推上遠端"
                return d
            d["unpushed_shas"] = shas
            main_ref = f"{remote}/{getattr(self.cfg, 'main_branch', 'main') or 'main'}"
            if self._all_own_commits(p, shas) or self._cherry_all_minus(p, main_ref):
                d["pushed_ok"] = True
            else:
                d["reason"] = f"分支 {branch} 沒有遠端對應，無法確認已推上遠端"
            return d
        # detached HEAD：HEAD 在任一遠端分支上就算已推；不在就看第 1、2 類（cherry 對遠端主線）
        rc, out = self._git(p, "branch", "-r", "--contains", "HEAD")
        if rc == 0 and out.strip():
            d["pushed_ok"] = True
            return d
        shas = self._rev_list(p, "HEAD", "--not", "--remotes")
        d["unpushed_shas"] = shas or []
        main_ref = f"{remote}/{getattr(self.cfg, 'main_branch', 'main') or 'main'}"
        if shas is not None and (self._all_own_commits(p, shas)
                                 or self._cherry_all_minus(p, main_ref)):
            d["pushed_ok"] = True
        else:
            d["reason"] = "目前 HEAD 不在任何遠端分支上（未推上遠端）"
        return d

    def _git_reason(self, p: str) -> Optional[str]:
        """git 兩關：status 乾淨、目前分支（或 HEAD）已推上遠端（含第 1、2 類豁免）。過回 None，沒過回原因（查不到一律當沒過）。"""
        return self._git_detail(p)["reason"]

    def _worktree_reason(self, p: str, prot: Set[str], procs: List[str], now: float) -> Tuple[Optional[str], float, str]:
        """五個條件全過才回 (None, 最新修改時間, 分支)；沒過回 (原因, 最新修改時間, 分支)。
        分支只在查到 git 狀態時有值（attached 才有，detached 回空字串）。"""
        mt = newest_mtime_full(p)
        rp = os.path.realpath(p)
        for q in prot:
            if q == rp or q.startswith(rp + os.sep) or rp.startswith(q + os.sep):
                return "租約或排隊工作仍在用", mt, ""
        if _in_use_by_procs(p, procs):
            return "有活行程的 cwd 或指令列指到它", mt, ""
        v = getattr(self.cfg, "disk_worktree_min_age_s", 86400)
        min_age = 86400 if v is None else int(v)
        if now - mt < min_age:
            return f"未超過 {min_age} 秒沒有檔案改動（最近改動約 {max(0, int(now - mt))} 秒前）", mt, ""
        d = self._git_detail(p)
        return d["reason"], mt, d.get("branch") or ""

    def _remove_worktree(self, path: str) -> int:
        sz = self._du(path)
        if not os.path.isdir(path):
            # 目錄已不在（例如被外部每日腳本刪了）：當成已清，不報錯
            log.info("磁碟清理第二階段：工作樹 %s 已不在，當成已清", path)
            return sz
        try:
            self._git(path, "worktree", "remove", "--force", path)
        except Exception:
            log.exception("git worktree remove 失敗：%s", path)
        if os.path.exists(path):
            shutil.rmtree(path, ignore_errors=True)
        log.info("磁碟清理第二階段：清掉工作樹 %s（約 %d MB）", path, sz)
        return sz

    def _sweep_worktrees(self, prot: Set[str], procs: List[str], usage: int, now: float,
                           cands: List[str]) -> Tuple[int, int, List[str], List[Dict]]:
        """從最舊的刪起，刪到 quota×worktree_target_ratio 以下就停。
        回 (freed, 新用量, 刪掉的路徑, 刪不掉的名單（含原因／分支／大小）)。"""
        ratio_v = getattr(self.cfg, "disk_worktree_target_ratio", 0.95)
        ratio = 0.95 if ratio_v is None else float(ratio_v)
        target = int(self.quota_mb * ratio)
        und: List[Dict] = []
        elig: List[Tuple[float, str]] = []
        for p in cands:
            if not os.path.isdir(p):
                continue
            reason, mt, branch = self._worktree_reason(p, prot, procs, now)
            if reason:
                und.append({"path": p, "reason": reason, "branch": branch or "-",
                            "size_mb": self._du(p)})
            else:
                elig.append((mt, p))
        removed: List[str] = []
        freed = 0
        for _mt, p in sorted(elig):            # 最舊的（最新改動最久以前）先刪
            if usage <= target:
                break
            if not os.path.isdir(p):
                removed.append(p)              # 已被外部刪掉（每日腳本）：當成已清，不報錯、不列刪不掉
                continue
            # 分類到刪之間花了時間，刪之前再確認一次——只看這棵本身（跟 _worktree_reason 一樣）：
            # 不可用 _protected 往上找主人，別棵 worktree 或專案根有活行程就會把每一棵都擋下。
            rp = os.path.realpath(p)
            if any(q == rp or q.startswith(rp + os.sep) or rp.startswith(q + os.sep) for q in prot):
                und.append({"path": p, "reason": "租約或排隊工作仍在用", "branch": "-", "size_mb": self._du(p)})
                continue
            if _in_use_by_procs(p, self._procs()):
                und.append({"path": p, "reason": "有活行程的 cwd 或指令列指到它", "branch": "-", "size_mb": self._du(p)})
                continue
            sz = self._remove_worktree(p)
            freed += sz
            usage = max(0, usage - sz)
            removed.append(p)
        return freed, usage, removed, und

    # ---------- blocked: disk（清不下去要叫）----------
    def note_blocked(self, pending: int) -> Optional[Dict]:
        """排隊器主行程每輪餵「還排著幾單」。超額＋有排隊單＋等超過 disk_blocked_after_s → 回 blocked 資訊；
        用量降回額度內、或沒有排隊單（恢復派單）就清掉回 None。"""
        now = self.clock()
        u = self.usage_mb
        over = bool(self.enabled and u is not None and u > self.quota_mb)
        if over and self.over_quota_since is None:
            self.over_quota_since = now
        if not over:
            self.over_quota_since = None
        if not over or pending <= 0:
            self._pending_since = None
            self.blocked_info = None
            return None
        if self._pending_since is None:
            self._pending_since = now
        start = max(self._pending_since, self.over_quota_since or self._pending_since)
        waited = now - start
        v = getattr(self.cfg, "disk_blocked_after_s", 600)
        after = 600 if v is None else int(v)
        if waited < after:
            self.blocked_info = None
            return None
        self.blocked_info = {"blocked": "disk", "usage_mb": int(u), "quota_mb": int(self.quota_mb),
                             "waited_min": int(waited // 60), "since": float(start),
                             "undeletable": list(self.undeletable_worktrees)}
        return self.blocked_info

    def blocked_snapshot(self) -> Optional[Dict]:
        """目前 blocked: disk 的一份複本（給 wt_gc 轉態判定與鉤子欄位用）；沒有 blocked 回 None。
        undeletable 清單複製一份，呼叫端改欄位名不會改到 blocked_info 本身。"""
        info = self.blocked_info
        if not isinstance(info, dict) or not info:
            return None
        out = dict(info)
        out["undeletable"] = list(info.get("undeletable") or [])
        return out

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
        self.undeletable_worktrees = []
        self.last_worktree_removed = []
        wt_cands = self._worktree_candidates()
        if usage > self.quota_mb and wt_cands:      # 第二階段：快取清完還是超額才整棵刪工作樹（刪到目標比例就停）
            f2, usage, removed2, und2 = self._sweep_worktrees(prot, procs, usage, now, wt_cands)
            freed += f2
            removed += removed2
            self.last_worktree_removed = removed2
            self.undeletable_worktrees = und2
            if und2:
                log.warning("磁碟清理第二階段：刪不掉的工作樹 %d 棵：%s", len(und2),
                            "；".join(f"{u['path']}（{u['reason']}）" for u in und2)[:4000])
        if usage > self.quota_mb:
            if self.over_quota_since is None:
                self.over_quota_since = now
        else:
            self.over_quota_since = None
            self.blocked_info = None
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
