"""工作樹自動清理（TOOL-JET-WT-GC）：卡結束自動刪樹、孤兒樹 2 小時刪、碟超過水位刪最舊的。

三段清理（每輪最多刪 MAX_PER_ROUND 棵，不卡主迴圈）：
  1. 看板事件：卡變成 merged／dropped 時刪掉它所有工作樹
     （git worktree list 分支對到卡的分支、tmp/cw/wt/<slug(分支)> 整名對到、
     tmp/wt_* 名字以卡號獨立 token 結尾對到，不可用裸子字串），
     每刪一棵印 ``JET_WT_GC why=card_done card=<id> path=<相對路徑> gb=<大小>``。
     卡被退（rejected 等還在開著的狀態）不刪。處理過且全刪完的卡記在記憶體裡，
     之後每輪不再重掃；刪不掉（使用中／保護／額滿）的下輪重試，不記。
  2. 對不到卡的孤兒樹：沒有對到任何開著的看板卡、而且 newest_mtime_full 超過
     ORPHAN_AGE_S（2 小時）沒動就刪，印 ``why=orphan``。
  3. 碟水位：專案用量（diskquota 的 measure_paths du 總和或 DiskGuard 量到的值）超過
     quota 的 80% 時，照最後修改時間舊→新刪「這輪沒租約、沒行程用著」的工作樹，
     刪到 70% 以下為止，印 ``why=disk ... used=<GB> quota=<GB>``；卡還開著也可刪。

不准刪的（明寫保護清單，命中印 ``JET_WT_GC_SKIP why=protected``，同一棵只印第一次防洗版）：
  jet 自己的版本樹（~/jet/releases、~/jet/current）、主 repo 根目錄本身、tmp/cw/tool、
  evidence／results 分支的工作樹（分支任一段是 evidence 或 results），
  以及相對 repo 根目錄在 .claude/worktrees/ 前綴底下的工作樹（Claude 遙控會話樹）。

刪之前的安全檢查（TOOL-DISK-AUTOCLEAN，三段都要過，任一成立不刪、印同格式 SKIP，同一原因同一棵只印一次）：
行程在用（``_in_use_by_procs`` 比 cwd／cmdline／environ）、已追蹤檔改到一半（``status --porcelain
--untracked-files=no`` 非空＝dirty）、有提交沒推上任何遠端（``rev-list HEAD --not --remotes=<remote>``
非空＝unpushed，例外：卡已 merged 且 HEAD 等於看板 submitted_commit 照刪）、git 讀不到／失敗＝git_err。
碟真的滿了寧可 blocked 著等人，也不刪沒過這道檢查的樹（why=disk 那段也一樣）。
blocked: disk 出現在 tick 轉態那一刻：馬上跑一輪（上限 60 秒）、叫 ``commands.disk_hook`` 一次
（stdin JSON，逾時 60 秒，出錯只記一筆），消失再叫 disk_cleared 一次，並發 info 事件
``disk_blocked``／``disk_cleared``；沒設鉤子就跳過鉤子那段。

``~/jet/sweep_old_worktrees.py``（每日 cron，repo 外）的邏輯收進這一支：掃的範圍
（tmp/wt_*、tmp/cw/wt/*）、活行程比對（cwd／cmdline／environ）、最新修改時間、
git worktree remove --force 加 prune、du 算大小，都是仿它與 diskquota.py。
舊 cron 先不改（換版那天才改指 ``python3 -m jet wt-gc --once``，見上線清單）；
它原本「6 小時／48 小時」那套改成上面的三段：孤兒 2 小時、卡結束不等時間、碟水位看用量。

主迴圈接法：serve._step 每輪呼叫 ``tick()``（serve 一輪 0.5 秒），實際清理每
WT_GC_POLL_S 秒最多跑一輪（主迴圈裡一輪另有 TIME_BUDGET_S 秒上限，逾時停手下輪再做），不另開執行緒；看板讀不到就印 JET_WT_GC_BOARD_FAIL，
退回本機資料庫的分支狀態當依據（merged 取得了才刪卡的樹，讀不到任何依據就整段跳過），
絕不炸主迴圈。CLI ``python3 -m jet wt-gc --once [--dry-run]`` 走同一支 ``run_once``。
"""
import glob
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set, Tuple

from .diskquota import du_mb, newest_mtime_full, _in_use_by_procs
from .item_results import board_destination
from .notify import read_token

log = logging.getLogger("jet.wt_gc")

WT_GC_POLL_S = 30.0          #主迴圈每 0.5 秒叫一次 tick，實際清理最多每隔這麼久一輪（對齊 jobs_poll_s 預設 30 秒）
TIME_BUDGET_S = 2.0          #主迴圈裡一輪清理最多花這麼多秒（量最新修改時間／刪樹都算），超過的下輪再做；CLI 放寬到 60 秒
ORPHAN_AGE_S = 7200          #對不到開著卡的工作樹，超過 2 小時沒動就刪（秒）
DISK_HIGH_RATIO = 0.80       #用量超過 quota 這比例才啟動碟水位清理
DISK_LOW_RATIO = 0.70        #碟水位清理刪到 quota 這比例以下就停
MAX_PER_ROUND = 20           #一輪最多刪幾棵，別卡主迴圈太久
BOARD_TIMEOUT_S = 5.0
DISK_HOOK_TIMEOUT_S = 60.0   # blocked: disk 鉤子逾時（規格：60 秒）
BLOCKED_ROUND_BUDGET_S = 60.0   # blocked 出現那輪的時間上限（規格：放寬到 CLI 那檔 60 秒）
DONE_STAGES = ("merged", "dropped")
PROTECTED_BRANCH_SEGMENTS = ("evidence", "results")   #分支任一段是這兩個就不刪（含 ci/results）
PROTECTED_REL_PATHS = ("tmp/cw/tool",)                #相對 repo 根目錄（整路徑比對）
PROTECTED_REL_PREFIXES = (".claude/worktrees/",)      #相對 repo 根目錄的前綴（該目錄底下整棵都不刪）
PROTECTED_ABS_ROOTS = ("~/jet/releases", "~/jet/current")   #jet 自己的版本樹


def slug(branch: str) -> str:
    """分支名→tmp/cw/wt 底下的目錄名（與 tools/dev/card_watch.py 的 slug 同一支）。"""
    return re.sub(r"[^A-Za-z0-9._-]", "_", str(branch or ""))


def card_done_stage(card) -> Optional[str]:
    """這張卡是不是已結束（merged／dropped）；還開著回 None。看板卡的 stage／status／phase 擇一對到就好。"""
    if not isinstance(card, dict):
        return None
    for k in ("stage", "status", "phase"):
        v = str(card.get(k) or "").strip().lower()
        if v in DONE_STAGES:
            return v
    return None


def derive_card_id(branch: str) -> str:
    """分支名反推卡號：去前綴（dev/ 之類第一段）、去尾巴的 -r<次數>、轉大寫（看板 branchFor 的逆運算）。"""
    b = str(branch or "").strip()
    if "/" in b:
        b = b.split("/", 1)[1]
    b = re.sub(r"-r\d+$", "", b)
    return b.upper().replace("_", "-")


def predicted_branch(card_id: str) -> str:
    """卡還沒有分支欄時，看板會給的分支名（board/src/worker.js branchFor：dev/＋卡號小寫、非英數._- 換 -）。"""
    return "dev/" + re.sub(r"[^a-z0-9._-]+", "-", str(card_id or "").lower())


def _name_matches_card(basename: str, card_id: str) -> bool:
    """tmp/wt_* 的名字是不是以這張卡的獨立 token 結尾（容忍 - 與 _ 混用：wt_tool_jet_wt_gc 也算）。

    不可用裸子字串：R3-2 不得對到 R3-2c（後接 c）、R3-20（後接 0）、R3-2-extra（後接 -），
    也不得對到 smoke 在 pr-net-smoke-counters 裡（前接 -、後接 -）。
    邊界定法（跟 tmp/wt_* 命名慣例配合）：
      * 前：開頭或 ``_`` 才算邊界。``_`` 是 wt_ 前綴、slug 的 / 與前綴詞（dev_、session_）的分隔符，
        本身不是卡號的一部分；英數字、``-``、``.`` 在前都擋下（那表示卡號是更長卡號的中段或尾段）。
      * 後：必須到名字結尾。英數字、``-``、``_``、``.`` 在後都擋下——``_`` 在後面可能接更長卡號的
        下一段（把 - 換成 _ 的寫法，如 _time、_extra），所以後面不准有任何字元。
    """
    low = str(basename or "").lower()
    cid = str(card_id or "").strip().lower()
    if not cid:
        return False
    dash = cid.replace("_", "-")
    variants: List[str] = []
    for v in (dash, dash.replace("-", "_")):
        if v and v not in variants:
            variants.append(v)
    for v in variants:
        pos = 0
        while True:
            i = low.find(v, pos)
            if i < 0:
                break
            before_ok = i == 0 or low[i - 1] == "_"
            after_ok = i + len(v) == len(low)
            if before_ok and after_ok:
                return True
            pos = i + 1
    return False


def repo_roots_from_cfg(cfg) -> List[str]:
    """要掃的工作樹在哪個 repo 底下：從設定 disk.worktree_globs 推出（部署機設定就是
    ``<repo>/tmp/wt_*`` 與 ``<repo>/tmp/cw/wt/*``）；沒設才退回 disk.measure_paths 裡以 tmp 結尾
    或本身是 repo 根（有 .git）的路徑。推不出來回空清單（呼叫端就整段不跑）。"""
    out: List[str] = []

    def add(p: str) -> None:
        p = os.path.abspath(os.path.expanduser(str(p)))
        if p and p not in out:
            out.append(p)

    for g in getattr(cfg, "disk_worktree_globs", None) or []:
        g = os.path.expanduser(str(g))
        static = re.split(r"[*?\[]", g, 1)[0].rstrip(os.sep)
        parts = [p for p in static.split(os.sep)]
        if "tmp" in parts:
            i = parts.index("tmp")
            root = os.sep.join(parts[:i]) or os.sep
            add(root)
    if not out:
        for p in getattr(cfg, "disk_measure_paths", None) or []:
            p = os.path.expanduser(str(p))
            if re.search(r"[*?\[]", p):
                continue
            p = os.path.abspath(p)
            if os.path.basename(p) == "tmp":
                add(os.path.dirname(p))
            elif os.path.isdir(os.path.join(p, ".git")):
                add(p)
    return out


def live_process_refs(proc: str = "/proc", exclude_pid: Optional[int] = None) -> List[str]:
    """所有活行程的 cwd、指令列、環境變數（字串清單），給「有沒有人在用」比對。
    仿 ~/jet/sweep_old_worktrees.py（diskquota.live_process_paths 只有前兩樣）；跳過自己（這支程式）。"""
    me = os.getpid() if exclude_pid is None else exclude_pid
    out: List[str] = []
    try:
        pids = [p for p in os.listdir(proc) if p.isdigit()]
    except OSError:
        return out
    for p in pids:
        if int(p) == me:
            continue
        try:
            out.append(os.readlink(os.path.join(proc, p, "cwd")))
        except OSError:
            pass
        for name in ("cmdline", "environ"):
            try:
                with open(os.path.join(proc, p, name), "rb") as f:
                    out.append(f.read().replace(b"\0", b" ").decode("utf-8", "replace"))
            except OSError:
                pass
    return out


def _run_git(argv: List[str]) -> Tuple[int, str]:
    """跑 git 指令回 (rc, 輸出)；跑不起來回 (-1, "")，不往上丟（同 diskquota._run_git）。"""
    try:
        r = subprocess.run(argv, capture_output=True, text=True, timeout=120)
        return r.returncode, (r.stdout or "") + ("" if r.returncode == 0 else (r.stderr or ""))
    except (OSError, subprocess.SubprocessError):
        return -1, ""


def _wt_gc_board_token_file(cfg) -> str:
    """wt-gc 專用看板權杖設定（wt_gc.board_token_file）的值。cfg 形狀容忍：
    Config 欄位 wt_gc_board_token_file、wt_gc 屬性（dict 或物件的 board_token_file）、
    或 cfg 本身是 dict（{"wt_gc": {"board_token_file": ...}}）。"""
    if isinstance(cfg, dict):
        v = cfg.get("wt_gc_board_token_file") or ""
        if v:
            return str(v)
        sec = cfg.get("wt_gc")
        if isinstance(sec, dict):
            return str(sec.get("board_token_file") or "")
        return ""
    v = getattr(cfg, "wt_gc_board_token_file", "") or ""
    if v:
        return str(v)
    sec = getattr(cfg, "wt_gc", None)
    if isinstance(sec, dict):
        return str(sec.get("board_token_file") or "")
    if sec is not None:
        return str(getattr(sec, "board_token_file", "") or "")
    return ""


def _board_token_sources(cfg) -> List[Tuple[str, str]]:
    """[(設定鍵名, 權杖檔), ...]：wt_gc.board_token_file 先讀，原 jobs／source／notify 三個照舊排後面，
    同一支檔去重（只留第一次出現的鍵名）。鍵名只給 401 時印出診斷用，不印權杖內容。"""
    out: List[Tuple[str, str]] = []

    def add(key: str, p) -> None:
        p = str(p or "")
        if p and p not in [q for _k, q in out]:
            out.append((key, p))

    add("wt_gc.board_token_file", _wt_gc_board_token_file(cfg))
    add("jobs.token_file", getattr(cfg, "jobs_token_file", "") or "")
    src = getattr(cfg, "source", None) or {}
    if isinstance(src, dict):
        add("source.token_file", src.get("token_file") or "")
    for d in getattr(cfg, "notify_destinations", None) or []:
        if isinstance(d, dict):
            add("notify.token_file", d.get("token_file") or "")
    return out


def _board_token_files(cfg) -> List[str]:
    """可能帶看板權杖的檔案（wt_gc 專用鍵先讀，jobs／source／notify 照舊排後面），照順序去重。"""
    return [p for _k, p in _board_token_sources(cfg)]


class BoardCardsFetcher:
    """讀看板全部卡（GET /api/cards?all=1，權杖先讀 wt_gc.board_token_file 專用鍵、其餘照既有設定）。
    帶 ETag：304 就沿用上一次成功的清單。讀不到回 None（呼叫端退回本機依據或整段跳過）；
    同樣的失敗原因只印第一次，防洗版；401 全滅時印 token=<設定鍵名>（只印鍵名，不印權杖內容）。"""

    def __init__(self, cfg, timeout: float = BOARD_TIMEOUT_S):
        self.cfg = cfg
        self.timeout = timeout
        self.base, _tf = board_destination(cfg)
        self._token_sources = _board_token_sources(cfg)
        self._tokens = [p for _k, p in self._token_sources]
        self._etag: Optional[str] = None
        self._cache: Optional[List[dict]] = None
        self._tok_ok: Optional[str] = None    # 上次成功的權杖檔（換權杖時 ETag 不沿用）
        self._warned: Set[str] = set()

    def _fail(self, why: str) -> None:
        if why not in self._warned:
            self._warned.add(why)
            log.warning("JET_WT_GC_BOARD_FAIL why=%s", why)

    def __call__(self) -> Optional[List[dict]]:
        if not self.base:
            self._fail("no_board_url")
            return None
        sources: List[Tuple[Optional[str], Optional[str]]] = list(self._token_sources) or [(None, None)]
        unauthorized_key: Optional[str] = None      # 第一個吃到 401／403 的設定鍵名（最後印 token=<鍵名>）
        for key_name, tf in sources:
            tok = ""
            if tf:
                try:
                    tok = read_token(tf)
                except Exception as e:
                    self._fail("token_read")
                    log.debug("JET_WT_GC_BOARD_FAIL token_read detail=%r", e)
                    continue
            if tf != self._tok_ok:
                self._etag = None
            headers = {"Accept": "application/json", "User-Agent": "relativistic-jet"}
            if tok:
                headers["Authorization"] = "Bearer " + tok
            if self._etag:
                headers["If-None-Match"] = self._etag
            req = urllib.request.Request(self.base + "/api/cards?all=1", headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    body = r.read(8 << 20)
                    etag = r.headers.get("ETag")
            except urllib.error.HTTPError as e:
                if e.code == 304 and self._cache is not None:
                    return self._cache
                if e.code in (401, 403):
                    if unauthorized_key is None:
                        unauthorized_key = key_name
                    continue                      # 這支權杖讀不到卡，換下一支設定裡的
                self._fail(f"http_{e.code}")
                return None
            except (urllib.error.URLError, OSError) as e:
                self._fail("unreachable")
                log.debug("JET_WT_GC_BOARD_FAIL unreachable detail=%r", e)
                return None
            try:
                data = json.loads(body.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                self._fail("bad_json")
                return None
            if isinstance(data, dict):
                data = data.get("cards") or data.get("entries") or data.get("items")
            if not isinstance(data, list) or not all(isinstance(x, dict) for x in data):
                self._fail("bad_payload")
                return None
            self._cache = data
            self._etag = etag
            self._tok_ok = tf
            self._warned.clear()
            return data
        if unauthorized_key:
            self._fail(f"unauthorized token={unauthorized_key}")   # 只印設定鍵名，不印權杖內容
        else:
            self._fail("unauthorized")
        return None


def cards_from_branch_rows(rows) -> List[dict]:
    """本機 branches 表（name／state）轉成跟看板卡同形狀的清單：merged 的當已結束，其餘當還開著。
    rejected 在這裡是還開著（卡被退回開發中，不刪樹）。"""
    out: List[dict] = []
    for r in rows or []:
        try:
            name, state = str(r["name"]), str(r["state"])
        except Exception:
            continue
        out.append({"id": derive_card_id(name), "branch": name,
                    "stage": "merged" if state == "merged" else "developing",
                    "status": state})
    return out


@dataclass
class Candidate:
    path: str        #工作樹絕對路徑
    branch: str      #目前分支（查不到回空字串）
    root: str        #所屬 repo 根目錄
    head: str = ""   #detached HEAD 的提交（有分支時空字串；ORPHAN-BRANCH 對開著的卡用）

    @property
    def rel(self) -> str:
        return os.path.relpath(self.path, self.root)


class WtGc:
    """一輪清理 = run_once()；主迴圈用 tick() 節流。各 provider 可注入（測試用暫存目錄與假資料）。"""

    def __init__(self, repo_roots: List[str],
                 cards_provider: Optional[Callable[[], Optional[List[dict]]]] = None,
                 fallback_cards_provider: Optional[Callable[[], Optional[List[dict]]]] = None,
                 protected_paths_provider: Optional[Callable[[], List[str]]] = None,
                 procs_provider: Optional[Callable[[], List[str]]] = None,
                 usage_provider: Optional[Callable[[], Optional[Tuple[int, int]]]] = None,
                 clock: Callable[[], float] = time.time,
                 du: Optional[Callable[[str], int]] = None,
                 git_run: Optional[Callable[[List[str]], Tuple[int, str]]] = None,
                 mtime_fn: Optional[Callable[[str], float]] = None,
                 poll_s: float = WT_GC_POLL_S, max_per_round: int = MAX_PER_ROUND,
                 orphan_age_s: float = ORPHAN_AGE_S, time_budget_s: float = TIME_BUDGET_S,
                 extra_protected_roots=(), worktree_remote: str = "origin",
                 blocked_provider: Optional[Callable[[], Optional[dict]]] = None,
                 disk_hook=None,
                 disk_hook_provider: Optional[Callable[[], object]] = None,
                 hook_runner: Optional[Callable[[object, bytes, float], Tuple[int, str]]] = None,
                 info_event: Optional[Callable[[str, str], None]] = None,
                 mode_provider: Optional[Callable[[], str]] = None):
        self.roots = [os.path.abspath(os.path.expanduser(str(r))) for r in repo_roots if r]
        self._cards = cards_provider
        self._fallback_cards = fallback_cards_provider
        self._protected_paths = protected_paths_provider or (lambda: [])
        self._procs = procs_provider or live_process_refs
        self._usage = usage_provider
        self.clock = clock
        self._du = du or du_mb
        self._git_run = git_run or _run_git
        self._mtime_fn = mtime_fn or newest_mtime_full
        self.time_budget_s = float(time_budget_s)
        self.poll_s = float(poll_s)
        self.max_per_round = max(1, int(max_per_round))
        self.orphan_age_s = float(orphan_age_s)
        self._extra_protected = [os.path.abspath(os.path.expanduser(str(p))) for p in extra_protected_roots if p]
        self._worktree_remote = str(worktree_remote or "origin")
        self._blocked_provider = blocked_provider
        self._disk_hook = disk_hook
        self._disk_hook_provider = disk_hook_provider
        self._hook_runner = hook_runner or self._run_disk_hook_cmd
        self._info_event = info_event
        self._mode_provider = mode_provider
        self._disk_blocked_active = False        #目前這一輪 blocked: disk 是否還在（轉態判定，tick 每次看 provider）
        self._disk_blocked_hook_tried = False    #同一次 blocked 是否已經叫過鉤子（只叫一次；出錯也算叫過，不重送）
        self._last_blocked_snapshot: Optional[dict] = None   #blocked 消失時要用來組 disk_cleared 欄位
        self._done_seen: Set[str] = set()       #已處理完（全刪掉或沒樹）的結束卡號
        self._skip_seen: Set[str] = set()       #已印過 skip 的路徑（protected／in_use／dirty／unpushed／git_err 各只印一次）
        self._last_run = 0.0

    # ---------- 接線（正式跑用；測試直接建 WtGc 注入） ----------
    @classmethod
    def from_scheduler(cls, sched) -> Optional["WtGc"]:
        """主迴圈接法：從 Scheduler 的設定／資料庫／DiskGuard 接出 providers。接不上（沒 repo 根等）回 None。"""
        cfg = getattr(sched, "cfg", None)
        con = getattr(sched, "con", None)
        if cfg is None or con is None:
            return None
        roots = repo_roots_from_cfg(cfg)
        if not roots:
            return None
        disk = getattr(sched, "disk", None)

        def usage():
            if disk is None or not getattr(disk, "enabled", False):
                return None
            if disk.usage_mb is None or not disk.quota_mb:
                return None                     #DiskGuard 還沒量過（背景清理每 sweep_s 一輪）：這輪不判碟水位
            return int(disk.usage_mb), int(disk.quota_mb)

        def protected():
            fn = getattr(sched, "_disk_protected", None)
            if callable(fn):
                try:
                    return list(fn() or [])
                except Exception:
                    return []
            return [getattr(j, "workdir", None) for j in getattr(sched, "jobs", {}).values() if getattr(j, "workdir", None)]

        def fallback():
            from . import store as _store
            cards = cards_from_branch_rows(_store.list_branches(con))
            seen = {c["branch"] for c in cards}
            for name in (getattr(sched, "_entries", None) or {}):
                if name not in seen:
                    cards.append({"id": derive_card_id(name), "branch": name, "stage": "developing"})
                    seen.add(name)
            return cards

        def blocked():
            fn = getattr(sched, "_disk_blocked_info", None)
            if callable(fn):
                return fn()
            d = getattr(sched, "disk", None)
            snap = getattr(d, "blocked_snapshot", None)
            if callable(snap):
                return snap()
            info = getattr(d, "blocked_info", None)
            return dict(info) if isinstance(info, dict) else None

        def disk_hook_now():
            return getattr(getattr(sched, "cfg", None), "disk_hook", None)

        def info_event(kind, detail=""):
            from . import store as _store
            _store.add_info_event(con, kind, None, detail)

        extra = [getattr(cfg, "work_dir", "")]   #jet 自己的 worktree 歸 DiskGuard，wt_gc 不碰
        return cls(roots, cards_provider=BoardCardsFetcher(cfg),
                   fallback_cards_provider=fallback, protected_paths_provider=protected,
                   usage_provider=usage, clock=getattr(sched, "clock", time.time) or time.time,
                   extra_protected_roots=extra,
                   worktree_remote=str(getattr(cfg, "disk_worktree_remote", "origin") or "origin"),
                   blocked_provider=blocked, disk_hook_provider=disk_hook_now,
                   info_event=info_event,
                   mode_provider=lambda: getattr(getattr(sched, "cfg", None), "wt_gc_mode", "on"))

    @classmethod
    def from_config(cls, cfg, repo_roots: Optional[List[str]] = None) -> "WtGc":
        """CLI 接法：設定檔來（看板權杖、碟用量現量、資料庫唯讀查在用的工作目錄）。"""
        roots = list(repo_roots) if repo_roots else repo_roots_from_cfg(cfg)

        def fallback():
            return _cards_from_db(cfg)

        def protected():
            return _db_protected_paths(cfg)

        def usage():
            return _usage_from_cfg(cfg)

        return cls(roots, cards_provider=BoardCardsFetcher(cfg),
                   fallback_cards_provider=fallback, protected_paths_provider=protected,
                   usage_provider=usage, time_budget_s=60.0,
                   worktree_remote=str(getattr(cfg, "disk_worktree_remote", "origin") or "origin"),
                   extra_protected_roots=[getattr(cfg, "work_dir", "")])

    # ---------- 主迴圈節流 ----------
    def _current_blocked(self) -> Optional[dict]:
        if self._blocked_provider is None:
            return None
        try:
            snap = self._blocked_provider()
        except Exception as e:
            log.warning("JET_WT_GC_FAIL why=blocked_provider detail=%r", e)
            return None
        if not isinstance(snap, dict) or not snap:
            return None
        return dict(snap)

    def _resolve_disk_hook(self):
        if self._disk_hook_provider is not None:
            try:
                return self._disk_hook_provider()
            except Exception as e:
                log.warning("JET_DISK_HOOK_FAIL why=hook_provider detail=%r", e)
                return None
        return self._disk_hook

    def _run_disk_hook_cmd(self, hook, data: bytes, timeout_s: float) -> Tuple[int, str]:
        argv = shlex.split(str(hook)) if isinstance(hook, str) else [str(x) for x in (hook or [])]
        if not argv:
            raise ValueError("disk_hook 是空的")
        cwd = self.roots[0] if self.roots and os.path.isdir(self.roots[0]) else None
        r = subprocess.run(argv, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           timeout=float(timeout_s), cwd=cwd)
        out = ((r.stdout or b"") + (r.stderr or b"")).decode("utf-8", "replace")
        return int(r.returncode), out

    def _call_disk_hook(self, payload: dict) -> bool:
        """叫一次 disk_hook（stdin JSON，逾時 60 秒）。沒設鉤子回 False；有叫（含出錯）回 True。
        鉤子出錯只記一筆，不影響排隊器。"""
        hook = self._resolve_disk_hook()
        if not hook:
            return False
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            rc, out = self._hook_runner(hook, data, DISK_HOOK_TIMEOUT_S)
        except Exception as e:
            log.warning("JET_DISK_HOOK_FAIL event=%s detail=%r", payload.get("event"), e)
            return True
        if int(rc or 0) != 0:
            log.warning("JET_DISK_HOOK_FAIL event=%s rc=%s detail=%s",
                        payload.get("event"), rc, str(out or "")[:200].replace("\n", " "))
        return True

    def _emit_disk_info(self, kind: str, payload: dict) -> None:
        if self._info_event is None:
            return
        detail = ("usage_mb=%s quota_mb=%s waited_min=%s freed_mb=%s undeletable=%s"
                  % (payload.get("usage_mb"), payload.get("quota_mb"), payload.get("waited_min"),
                     payload.get("freed_mb", 0), len(payload.get("undeletable") or [])))
        try:
            self._info_event(kind, detail)
        except Exception as e:
            log.warning("JET_WT_GC_FAIL why=disk_info_event kind=%s detail=%r", kind, e)

    def tick(self, now: Optional[float] = None, force: bool = False) -> Dict:
        """主迴圈每輪叫一次；離上次實際清理不到 poll_s 就直接回（不讀看板、不掃樹）。
        例外：blocked: disk 轉態在節流之前就判定——出現那一刻馬上跑一輪（60 秒上限）並叫鉤子一次，
        消失時再叫 disk_cleared 一次；同一次 blocked 不重叫。"""
        now = self.clock() if now is None else float(now)
        mode = self._mode()
        if mode == "off":
            return {"deleted": [], "dry": [], "skipped": True, "mode": "off"}
        if mode == "dry":                          #只印不刪：照 --dry-run 一樣跑（節流照舊、不叫碟鉤子）
            if not force and self._last_run and now - self._last_run < self.poll_s:
                return {"deleted": [], "dry": [], "skipped": True, "mode": "dry"}
            self._last_run = now
            out = self.run_once(now=now, dry_run=True)
            out["mode"] = "dry"
            return out
        snap = self._current_blocked()
        if snap is not None and not self._disk_blocked_active:
            self._disk_blocked_active = True
            self._disk_blocked_hook_tried = False
            und_in: List = list(snap.get("undeletable") or [])
            self._last_blocked_snapshot = {
                "usage_mb": snap.get("usage_mb"), "quota_mb": snap.get("quota_mb"),
                "waited_min": snap.get("waited_min"), "since": snap.get("since"),
                "undeletable": und_in,
            }
            self._last_run = now
            summary = self.run_once(now=now, time_budget_s=BLOCKED_ROUND_BUDGET_S)
            und: List = list(und_in)
            seen_p = set()
            for ent in und:
                seen_p.add(str(ent.get("path")) if isinstance(ent, dict) else str(ent))
            for sk in summary.get("skipped") or []:
                p = str(sk.get("path") or "")
                if p and p not in seen_p:
                    und.append({"path": p, "reason": str(sk.get("why") or "")})
                    seen_p.add(p)
            payload: Dict = {"event": "disk_blocked",
                             "usage_mb": snap.get("usage_mb"), "quota_mb": snap.get("quota_mb"),
                             "waited_min": snap.get("waited_min"),
                             "undeletable": und, "freed_mb": int(summary.get("freed_mb") or 0)}
            if snap.get("since") is not None:
                payload["since"] = snap.get("since")
            self._disk_blocked_hook_tried = self._call_disk_hook(payload)
            self._emit_disk_info("disk_blocked", payload)
            return summary
        if snap is None and self._disk_blocked_active:
            last = self._last_blocked_snapshot or {}
            self._disk_blocked_active = False
            tried = self._disk_blocked_hook_tried
            self._disk_blocked_hook_tried = False
            self._last_blocked_snapshot = None
            payload = {"event": "disk_cleared",
                       "usage_mb": last.get("usage_mb"), "quota_mb": last.get("quota_mb"),
                       "waited_min": last.get("waited_min"),
                       "undeletable": list(last.get("undeletable") or []), "freed_mb": 0}
            if last.get("since") is not None:
                payload["since"] = last.get("since")
            if tried:
                self._call_disk_hook(payload)
            self._emit_disk_info("disk_cleared", payload)
            if not force and self._last_run and now - self._last_run < self.poll_s:
                return {"deleted": [], "dry": [], "skipped": True, "freed_mb": 0, "disk_cleared": True}
        if not force and self._last_run and now - self._last_run < self.poll_s:
            return {"deleted": [], "dry": [], "skipped": True}
        self._last_run = now
        return self.run_once(now=now)

    def _mode(self) -> str:
        """wt_gc.mode（off／dry／on），每輪問；provider 出錯或給怪值一律當 on 以外的安全值 dry。"""
        if self._mode_provider is None:
            return "on"
        try:
            m = str(self._mode_provider() or "on").strip().lower()
        except Exception:
            return "dry"
        return m if m in ("off", "dry", "on") else "dry"

    # ---------- 一輪清理 ----------
    def run_once(self, now: Optional[float] = None, dry_run: bool = False,
                 time_budget_s: Optional[float] = None) -> Dict:
        now = self.clock() if now is None else float(now)
        summary: Dict = {"deleted": [], "dry": [], "skipped_protected": [], "board_ok": False,
                         "freed_mb": 0, "skipped": []}
        if not self.roots:
            return summary
        budget = [self.max_per_round]      #list 包著，方便內層函式扣額度
        budget_s = self.time_budget_s if time_budget_s is None else float(time_budget_s)
        deadline = time.monotonic() + budget_s   #主迴圈裡別卡太久：逾時就停手，剩下的下輪再做
        self._head_cache = {}                #卡分支頭每輪重查
        cards = self._fetch_cards()
        summary["board_ok"] = cards is not None
        try:
            prot = {os.path.realpath(p) for p in (self._protected_paths() or []) if p}
        except Exception as e:
            log.warning("JET_WT_GC_FAIL why=protected_paths detail=%r", e)
            prot = set()
        cands = self._collect_candidates()
        try:
            procs_snapshot = self._procs() or []
        except Exception:
            procs_snapshot = []
        attempted: Set[str] = set()        #這輪試過刪的（含被保護／使用中擋下），後面段落不再重試同一棵

        def try_delete(cand: Candidate, why: str, card_id: str = "",
                       used_mb: Optional[int] = None, quota_mb: Optional[int] = None,
                       card: Optional[dict] = None) -> Tuple[str, int]:
            """刪一棵（dry_run 只印不刪）。回 (結果, 大小MB)。
            保護／使用中／git 安全檢查（dirty／unpushed／git_err）／額滿都不刪；三段清理共用這道檢查。"""
            attempted.add(os.path.realpath(cand.path))

            def record_skip(skip_why: str) -> None:
                summary["skipped"].append({"path": cand.rel, "why": skip_why})
                key = skip_why + ":" + os.path.realpath(cand.path)
                if key not in self._skip_seen:
                    self._skip_seen.add(key)
                    log.info("JET_WT_GC_SKIP why=%s path=%s", skip_why, cand.rel)

            if self._is_protected(cand):
                summary["skipped_protected"].append(cand.rel)
                record_skip("protected")
                return "protected", 0
            if self._in_use(cand.path, prot, procs_snapshot):
                record_skip("in_use")
                return "in_use", 0
            if budget[0] <= 0 or time.monotonic() > deadline:
                return "budget", 0
            git_skip = self._git_safety_skip(cand, card)
            if git_skip:
                record_skip(git_skip)
                return git_skip, 0
            sz = int(self._du(cand.path) or 0)
            gb = sz / 1024.0
            extra = f" used={used_mb / 1024.0:.2f} quota={quota_mb / 1024.0:.2f}" if used_mb is not None and quota_mb else ""
            who = f" card={card_id}" if card_id else ""
            if dry_run:
                budget[0] -= 1
                summary["dry"].append(cand.rel)
                log.info("JET_WT_GC why=%s%s path=%s gb=%.2f%s dry=1", why, who, cand.rel, gb, extra)
                return "dry", sz
            if not self._remove_worktree(cand):
                log.warning("JET_WT_GC_FAIL why=%s path=%s", why, cand.rel)
                return "failed", sz
            budget[0] -= 1
            summary["deleted"].append(cand.rel)
            summary["freed_mb"] = int(summary.get("freed_mb") or 0) + sz
            log.info("JET_WT_GC why=%s%s path=%s gb=%.2f%s", why, who, cand.rel, gb, extra)
            return "deleted", sz

        done_cards: List[dict] = []
        open_cards: List[dict] = []
        if cards is not None:
            done_cards = [c for c in cards if card_done_stage(c)]
            open_cards = [c for c in cards if not card_done_stage(c)]
            # 1. 卡結束：刪它所有樹（對到分支／cw slug 精確路徑／wt_* 名字 token 路徑）
            for card in done_cards:
                cid = str(card.get("id") or derive_card_id(card.get("branch") or ""))
                if cid in self._done_seen and not dry_run:
                    continue
                matches = [c for c in cands if self._matches_card(c, card)]
                all_ok = True
                for cand in sorted(matches, key=lambda c: c.path):
                    rp = os.path.realpath(cand.path)
                    if cand.rel in summary["deleted"] or cand.rel in summary["dry"]:
                        continue
                    # 名字路徑是啟發式：只靠名字對到已結束卡、又同時對到任何開著的卡時不刪（_ 寫法尾段
                    # 歧義如 BOT-01 對到 fh_bot_01），等開卡結束再由它那段刪。精確路徑對到已結束卡不受此限。
                    if self._matches_card_by_name(cand, card) and not self._matches_card_exact(cand, card):
                        open_hit = ""
                        for oc in open_cards:
                            if self._matches_card(cand, oc):
                                open_hit = str(oc.get("id") or derive_card_id(oc.get("branch") or ""))
                                break
                        if open_hit:
                            key = f"open_match:{cid}:{rp}"
                            if key not in self._skip_seen:
                                self._skip_seen.add(key)
                                log.info("JET_WT_GC_SKIP why=open_card_match card=%s open_card=%s path=%s",
                                         cid, open_hit, cand.rel)
                            all_ok = False
                            continue
                    st, _sz = try_delete(cand, "card_done", cid, card=card)
                    attempted.add(rp)
                    if st not in ("deleted", "dry"):
                        all_ok = False        #使用中／保護／額滿：不記處理過，下輪重試
                if all_ok and not dry_run and cid:
                    self._done_seen.add(cid)
            # 2. 孤兒：沒對到開著的卡、沒對到已結束的卡、2 小時沒動
            for cand in sorted(cands, key=lambda c: c.path):
                if budget[0] <= 0 or time.monotonic() > deadline:
                    break
                if os.path.realpath(cand.path) in attempted:
                    continue
                hit = None
                for c in open_cards:
                    how = self._matches_open_card(cand, c)
                    if how:
                        hit = (c, how)
                        break
                if hit is not None:
                    if hit[1] != "name":          #名字比對是原本就認得的；新認得的（分支／HEAD）才印
                        key = "open_card_branch:" + os.path.realpath(cand.path)
                        if key not in self._skip_seen:
                            self._skip_seen.add(key)
                            log.info("JET_WT_GC_SKIP why=open_card_branch card=%s path=%s",
                                     str(hit[0].get("id") or derive_card_id(hit[0].get("branch") or "")), cand.rel)
                    continue
                if any(self._matches_card(cand, c) for c in done_cards):
                    continue                  #已結束的卡歸第 1 段管（可能這輪被使用中擋下，下輪再試）
                if now - self._mtime_fn(cand.path) <= self.orphan_age_s:
                    continue
                try_delete(cand, "orphan")
        # 3. 碟水位：超過 80% 就從最舊的刪到 70% 以下（卡還開著也可刪；保護／使用中跳過）
        usage = None
        try:
            usage = self._usage() if self._usage else None
        except Exception as e:
            log.warning("JET_WT_GC_FAIL why=disk_usage detail=%r", e)
        if usage:
            used_mb, quota_mb = int(usage[0]), int(usage[1])
            if quota_mb > 0 and used_mb > quota_mb * DISK_HIGH_RATIO:
                scored: List[Tuple[float, str, Candidate]] = []
                for c in cands:               #量最新修改時間也要算進時間預算，逾時就用已量到的先刪
                    if time.monotonic() > deadline:
                        break
                    if os.path.realpath(c.path) in attempted:
                        continue
                    scored.append((self._mtime_fn(c.path), c.path, c))
                ordered = [c for _mt, _p, c in sorted(scored)]
                cur = used_mb
                for cand in ordered:
                    if cur <= quota_mb * DISK_LOW_RATIO or budget[0] <= 0:
                        break
                    st, sz = try_delete(cand, "disk", used_mb=cur, quota_mb=quota_mb)
                    if st in ("deleted", "dry"):
                        cur = max(0, cur - sz)
                if cur > quota_mb * DISK_LOW_RATIO:
                    log.warning("JET_WT_GC_DISK_STUCK used=%.2f quota=%.2f", cur / 1024.0, quota_mb / 1024.0)
        return summary

    # ---------- 讀卡 ----------
    def _fetch_cards(self) -> Optional[List[dict]]:
        cards: Optional[List[dict]] = None
        if self._cards is not None:
            try:
                cards = self._cards()
            except Exception as e:            #讀看板出任何錯都不炸主迴圈（印一行，下輪再試）
                log.warning("JET_WT_GC_BOARD_FAIL why=%s detail=%r", type(e).__name__, e)
                cards = None
        if cards is None and self._fallback_cards is not None:
            try:
                fb = self._fallback_cards()
            except Exception as e:
                log.warning("JET_WT_GC_BOARD_FALLBACK_FAIL why=%s detail=%r", type(e).__name__, e)
                fb = None
            if fb is not None:
                log.info("JET_WT_GC_BOARD_FALLBACK n=%d", len(fb))
                cards = fb
        return cards

    # ---------- 候選工作樹 ----------
    def _collect_candidates(self) -> List[Candidate]:
        """git worktree list 的登記樹＋tmp/wt_*、tmp/cw/wt/* 底下的目錄（聯集，主 repo 本身不列）。"""
        by_path: Dict[str, Candidate] = {}
        for root in self.roots:
            git_branch: Dict[str, str] = {}
            git_head: Dict[str, str] = {}
            rc, out = self._git_run(["git", "-C", root, "worktree", "list", "--porcelain"])
            if rc == 0:
                path = branch = head = ""
                detached = False
                blocks = (out or "").splitlines() + [""]
                for ln in blocks:
                    if ln.startswith("worktree "):
                        path = ln[len("worktree "):].strip()
                        branch = head = ""
                        detached = False
                    elif ln.startswith("HEAD "):
                        head = ln[len("HEAD "):].strip()
                    elif ln.strip() == "detached":
                        detached = True
                    elif ln.startswith("branch refs/heads/"):
                        branch = ln[len("branch refs/heads/"):].strip()
                    elif not ln.strip() and path:
                        git_branch[os.path.realpath(path)] = branch
                        if detached and head:
                            git_head[os.path.realpath(path)] = head
                        path = branch = head = ""
                        detached = False
            dirs: Dict[str, str] = {}
            for pat in (os.path.join(root, "tmp", "wt_*"), os.path.join(root, "tmp", "cw", "wt", "*")):
                for p in sorted(glob.glob(pat)):
                    if os.path.isdir(p) and not os.path.islink(p):
                        dirs[os.path.realpath(p)] = git_branch.get(os.path.realpath(p), "")
            for rp, br in list(git_branch.items()):
                if rp == os.path.realpath(root):
                    continue                  #主 repo 本身永遠不列（保護清單第一條也是它）
                dirs.setdefault(rp, br)
            for rp, br in dirs.items():
                if rp == os.path.realpath(root):
                    continue
                by_path[rp] = Candidate(rp, br, root, git_head.get(rp, ""))
        return [by_path[k] for k in sorted(by_path)]

    def _matches_card_exact(self, cand: Candidate, card: dict) -> bool:
        """精確對到卡的路徑（保留原判法，不准放寬）：
        git 登記分支 == 卡分支，或路徑是 tmp/cw/wt/<slug(分支)>——slug 是整名相等（含 predicted_branch
        推導出的名字），不是子字串，長卡號如 R3-2c 的 slug 不會對到 R3-2。"""
        branch = str(card.get("branch") or "")
        cid = str(card.get("id") or derive_card_id(branch))
        if branch and cand.branch and cand.branch == branch:
            return True
        cw_names = {slug(branch)} if branch else set()
        if cid:
            cw_names.add(slug(predicted_branch(cid)))
        if os.path.basename(os.path.dirname(cand.path)) == "wt" and os.path.basename(cand.path) in cw_names \
                and os.path.basename(os.path.dirname(os.path.dirname(cand.path))) == "cw":
            return True
        return False

    def _matches_card_by_name(self, cand: Candidate, card: dict) -> bool:
        """tmp/wt_* 名字路徑：名字以卡號獨立 token 結尾才算（見 _name_matches_card，不可用裸子字串）。"""
        branch = str(card.get("branch") or "")
        cid = str(card.get("id") or derive_card_id(branch))
        parent = os.path.basename(os.path.dirname(cand.path))
        return parent == "tmp" and os.path.basename(cand.path).startswith("wt_") \
            and _name_matches_card(os.path.basename(cand.path), cid)

    def _branch_head(self, root: str, branch: str) -> str:
        """卡分支現在的頭（遠端參照優先，沒有才看本地分支）；查不到回空字串。同一輪同一分支只查一次。"""
        key = (root, branch)
        cache = self.__dict__.setdefault("_head_cache", {})
        if key not in cache:
            sha = ""
            for ref in (f"refs/remotes/{self._worktree_remote}/{branch}", f"refs/heads/{branch}"):
                rc, out = self._git_run(["git", "-C", root, "rev-parse", "--verify", "-q", ref])
                if rc == 0 and (out or "").strip():
                    sha = (out or "").strip().splitlines()[0]
                    break
            cache[key] = sha
        return cache[key]

    def _matches_open_card(self, cand: Candidate, card: dict) -> Optional[str]:
        """孤兒判斷用（ORPHAN-BRANCH）：這棵樹是不是這張開著的卡的。回對法（name／branch／detached_head），沒對到回 None。
        分支名等於卡分支、或 detached HEAD 等於卡分支頭／submitted_commit，任一成立都算；原本的名字比對保留。"""
        if self._matches_card_by_name(cand, card):
            return "name"
        if self._matches_card_exact(cand, card):
            return "branch"
        if cand.head:
            h = cand.head.lower()
            for k in ("submitted_commit", "head", "commit"):
                v = str(card.get(k) or "").strip().lower()
                if len(v) >= 7 and (h.startswith(v) or v.startswith(h)):
                    return "detached_head"
            branch = str(card.get("branch") or "")
            if branch:
                bh = self._branch_head(cand.root, branch).lower()
                if bh and bh == h:
                    return "detached_head"
        return None

    def _matches_card(self, cand: Candidate, card: dict) -> bool:
        """這棵樹是不是這張卡的：精確路徑（分支／cw slug 整名）或 tmp/wt_* 名字 token 路徑。"""
        return self._matches_card_exact(cand, card) or self._matches_card_by_name(cand, card)

    # ---------- 保護與使用中 ----------
    def _is_protected(self, cand: Candidate) -> bool:
        rp = os.path.realpath(cand.path)
        root = os.path.realpath(cand.root)
        if rp == root:
            return True
        try:
            rel = os.path.relpath(rp, root)
        except ValueError:
            rel = ""
        for pre in PROTECTED_REL_PATHS:
            if rel == pre or rel.startswith(pre + os.sep):
                return True
        for pre in PROTECTED_REL_PREFIXES:
            pfx = str(pre).strip("/").replace("/", os.sep)
            if rel == pfx or rel.startswith(pfx + os.sep):
                return True
        for pre in list(PROTECTED_ABS_ROOTS) + self._extra_protected:
            ap = os.path.realpath(os.path.expanduser(str(pre)))
            if ap and (rp == ap or rp.startswith(ap + os.sep)):
                return True
        br = cand.branch or ""
        for pfx in ("refs/heads/", "refs/remotes/origin/", "refs/remotes/"):
            if br.startswith(pfx):
                br = br[len(pfx):]
                break
        segs = [s.lower() for s in br.split("/") if s]
        if any(s in PROTECTED_BRANCH_SEGMENTS for s in segs):
            return True
        if os.path.basename(rp).lower() in PROTECTED_BRANCH_SEGMENTS \
                and os.path.basename(os.path.dirname(rp)) == "wt":
            return True                       #tmp/cw/wt/<evidence|results> 這種登記外的目錄
        return False

    def _in_use(self, path: str, prot: Set[str], procs=None) -> bool:
        """租約／排隊工作的工作目錄（主迴圈快照）或活行程的 cwd／指令列／環境變數指到這棵樹。
        procs 是這一輪開頭的快照（掃一次就好，不逐棵重掃 /proc）。"""
        rp = os.path.realpath(path)
        for q in prot:
            if q == rp or q.startswith(rp + os.sep) or rp.startswith(q + os.sep):
                return True
        if procs is None:
            try:
                procs = self._procs() or []
            except Exception:
                procs = []
        return _in_use_by_procs(path, procs)

    def _git_safety_skip(self, cand: Candidate, card: Optional[dict] = None) -> Optional[str]:
        """刪樹前 git 安全檢查（規格第 1 點）：回 why（dirty／unpushed／git_err）或 None＝可刪。
        - git 讀不到（rev-parse／status／rev-list 任一失敗）→ git_err；
        - status --porcelain --untracked-files=no 非空 → dirty（只看已追蹤檔，沒追蹤的產物不算）；
        - rev-list HEAD --not --remotes=<disk_worktree_remote> 非空 → unpushed；
          例外：卡已 merged 且 HEAD 等於看板該卡 submitted_commit（最後一次送審）就照刪。
        行程在用（in_use）不在這裡，在 try_delete 用 _in_use_by_procs 先判，順序照舊：protected → in_use → git。"""
        rc, _out = self._git_run(["git", "-C", cand.path, "rev-parse", "--git-dir"])
        if rc != 0:
            return "git_err"
        rc, out = self._git_run(["git", "-C", cand.path, "status", "--porcelain", "--untracked-files=no"])
        if rc != 0:
            return "git_err"
        if str(out or "").strip():
            return "dirty"
        rc, head_out = self._git_run(["git", "-C", cand.path, "rev-parse", "HEAD"])
        if rc != 0:
            return "git_err"
        head = str(head_out or "").strip().lower()
        remote = str(self._worktree_remote or "origin")
        rc, out = self._git_run(["git", "-C", cand.path, "rev-list", "HEAD", "--not", f"--remotes={remote}"])
        if rc != 0:
            return "git_err"
        if str(out or "").strip():
            submitted = ""
            if isinstance(card, dict):
                submitted = str(card.get("submitted_commit") or "").strip().lower()
            if submitted and head and submitted == head and card_done_stage(card) == "merged":
                return None
            return "unpushed"
        return None

    def _remove_worktree(self, cand: Candidate) -> bool:
        """git worktree remove --force 加 prune；沒登記的目錄 remove 會失敗，再整棵刪（仿 diskquota）。"""
        self._git_run(["git", "-C", cand.root, "worktree", "remove", "--force", cand.path])
        self._git_run(["git", "-C", cand.root, "worktree", "prune"])
        if os.path.exists(cand.path):
            shutil.rmtree(cand.path, ignore_errors=True)
        return not os.path.exists(cand.path)


# ---------- CLI 用：資料庫唯讀與碟用量 ----------

def _open_db_readonly(cfg):
    from . import maintenance, ops
    return ops.open_readonly(maintenance.db_path(getattr(cfg, "state_dir", "")))


def _cards_from_db(cfg) -> Optional[List[dict]]:
    con = None
    try:
        con = _open_db_readonly(cfg)
        rows = con.execute("SELECT name, state FROM branches").fetchall()
    except Exception:
        return None
    finally:
        if con is not None:
            con.close()
    return cards_from_branch_rows(rows)


def _db_protected_paths(cfg) -> List[str]:
    """資料庫裡排隊中／執行中工作的工作目錄（runs／jetjobs 的 queued／running／pushing）。"""
    out: List[str] = []
    con = None
    try:
        con = _open_db_readonly(cfg)
        for tbl in ("runs", "jetjobs"):
            try:
                out += [r[0] for r in con.execute(
                    f"SELECT workdir FROM {tbl} WHERE status IN ('queued','running','pushing') AND workdir IS NOT NULL")]
            except Exception:
                pass
    except Exception:
        return []
    finally:
        if con is not None:
            con.close()
    return out


def _usage_from_cfg(cfg) -> Optional[Tuple[int, int]]:
    """專案碟用量現量：disk.measure_paths 各路徑 du 總和＋quota_mb（diskquota 同一套）。"""
    from .diskquota import DiskGuard
    guard = DiskGuard(cfg, os.path.join(getattr(cfg, "work_dir", "work") or "work", "wt"))
    quota = guard.quota_mb
    if not quota:
        return None
    used = sum(int(du_mb(p) or 0) for p in guard.measure_paths())
    return used, quota


def run_wt_gc_once(cfg=None, repo_roots: Optional[List[str]] = None, dry_run: bool = False,
                   cards_provider=None, **kw) -> Dict:
    """跑一輪清理（CLI 與測試共用）。有注入 cards_provider 就用注入的（不讀真看板），其餘照 from_config。"""
    if cfg is None and cards_provider is None:
        raise ValueError("run_wt_gc_once 需要 cfg 或注入的 cards_provider")
    if cards_provider is not None and cfg is None:
        gc = WtGc(repo_roots or [], cards_provider=cards_provider, **kw)
    elif cards_provider is not None:
        gc = WtGc.from_config(cfg, repo_roots)
        gc._cards = cards_provider
    else:
        gc = WtGc.from_config(cfg, repo_roots)
    return gc.run_once(dry_run=dry_run)
