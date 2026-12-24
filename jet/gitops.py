"""Git 操作（DESIGN 原則 1、4）。對被測專案只准兩種寫入：
fast_forward_main、delete_branch。其餘都在自己的 work_dir 副本（一個 bare 鏡像）裡做。

需要 git ≥ 2.38（用 `merge-tree --write-tree` 做不碰工作目錄的三方合併）。只用標準庫。

堆疊分支：content_id／changed_files／conflicts_with 的 base 由呼叫端給（堆疊分支給父分支 head），
指紋與改動檔只看 merge-base(分支, base)..分支。stack 自己偵測：已疊進去的分支裡，head 是這條分支祖先的，
就以它（最新的那個）當共同祖先，這樣子分支只套自己的那一段，不會跟已壓合的父分支撞自己。
"""
import contextlib
import fnmatch
import logging
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, ContextManager, Dict, Iterator, List, Optional, Protocol, Sequence, Tuple

log = logging.getLogger("jet")
MIN_GIT = (2, 38)
EMPTY_ID = "empty"  # 沒有任何改動的分支的內容指紋

# 壓合提交用固定身分與時間，同樣的輸入一定得到同樣的 sha
_IDENT = {
    "GIT_AUTHOR_NAME": "jet", "GIT_AUTHOR_EMAIL": "jet@localhost",
    "GIT_COMMITTER_NAME": "jet", "GIT_COMMITTER_EMAIL": "jet@localhost",
}


def storable(s: str) -> str:
    """git 輸出要存進資料庫、寫檔或當訊息送出去之前用：把 surrogateescape 留下的非 UTF-8 位元組換成「�」。
    還要拿回去餵 git 的字串不要轉（轉了就對不到原本的檔）。"""
    return s.encode("utf-8", "surrogateescape").decode("utf-8", "replace")


class GitError(Exception):
    pass


class MainMoved(GitError):
    """fast_forward_main 時遠端 main 已不是 expect_main。"""


class StaleBranch(GitError):
    """遠端分支已不是預期的 sha。"""


@dataclass
class StackResult:
    kept: List[int]        # 疊進去的項目在輸入裡的位置（跟前面撞檔的被略過）
    prefixes: List[str]    # prefixes[i]＝疊完 kept[0..i] 之後的提交 sha
    empty: List[int] = field(default_factory=list)   # 壓出來內容是空的（跟前一個 tree 一樣）的項目位置：不算疊進去，呼叫端不准標已合入
    failed: Dict[int, str] = field(default_factory=dict)   # 重產（compose.regen）失敗的項目位置 → 退回原因一行；不算疊進去
    regen: Dict[int, str] = field(default_factory=dict)    # 有加「排隊器：重產」提交的項目位置 → 重產提交 sha（prefixes 已是它）


@dataclass
class RegenCfg:
    """compose.regen：疊好之後在排隊器自己的 worktree 跑 cmd，只准改 paths 裡的檔；只在 paths 裡撞檔時取 main 那邊再重產。"""
    cmd: List[str]
    paths: List[str]
    timeout_s: float = 180
    message: str = "排隊器：重產產生檔"


REGEN_MSG = RegenCfg.message


class Repo(Protocol):
    def fetch(self) -> None: ...
    def list_branches(self) -> Dict[str, str]:
        """符合 branch_patterns 的遠端分支 → head sha。"""
    def main_sha(self) -> str: ...
    def remote_branch_sha(self, branch: str) -> Optional[str]:
        """遠端分支現在的頭（rev-parse origin/<分支>）；不存在回 None。合入當下現場比對用。"""
    def content_id(self, branch_sha: str, base_sha: str) -> str:
        """分支相對 base 的內容指紋（patch-id）；重疊到新 main 不變。
        堆疊分支的 base 是父分支的 head，父合入後重算（相對 main）應該相同。"""
    def changed_files(self, branch_sha: str, base_sha: str) -> List[str]: ...
    def conflicts_with(self, branch_sha: str, base_sha: str) -> bool:
        """這條分支疊到 base 上會不會撞檔。"""
    def drop_check(self, branch: str, superseded_by: Optional[str] = None) -> Dict[str, object]:
        """放棄防呆：branch 的改動是否已全部在目標（superseded_by 的頭，沒有就 main）裡。"""
    def stack(self, base_sha: str, items: List[Tuple[str, str]]) -> StackResult:
        """items＝[(分支名, head sha)]。每條壓成一個提交、依序疊在 base 上。
        跟前面已疊進去的撞檔的那條略過（不在 kept 裡），其餘照疊。
        同樣輸入必須產生同樣的 sha（提交者、時間固定），方便重疊與比對。"""
    def worktree(self, sha: str) -> ContextManager[str]:
        """在 work_dir 檢出 sha 的唯讀副本，離開時清掉。"""
    def fast_forward_main(self, sha: str, expect_main: str) -> None:
        """推 main：遠端 main 必須仍是 expect_main，否則丟 MainMoved。絕不 force。
        推失敗而遠端 main 沒動時退避重試（見 GitRepo.PUSH_RETRY_DELAYS_S）；遠端已動不重試。"""
    def is_ancestor(self, a: str, b: str) -> bool:
        """a 是不是 b 的祖先（含相同）。復原時用來看批測的終點有沒有已經進了 main。"""
    def branch_sha(self, branch: str) -> Optional[str]:
        """遠端這條分支現在的頭；沒有這條分支回 None。"""
    def push_branch_ff(self, sha: str, branch: str, expect: str) -> None:
        """把遠端 branch 從 expect 快轉到 sha。不是快轉、遠端已經不是 expect 都丟 GitError。絕不 force。"""
    def delete_branch(self, name: str, expect_sha: str) -> None:
        """刪已合入的分支；sha 對不上就不刪。"""
    def create_branch(self, sha: str, branch: str) -> None:
        """遠端還沒有 branch 時建一條指向 sha（TOOL-STAGING-CYCLE 第一次切版）。已經有就丟 GitError，絕不 force。"""
    def back_merge(self, src_sha: str, main_sha: str) -> Tuple[Optional[str], List[str]]:
        """在副本裡做 `merge --no-ff src` 進 main（不碰工作目錄、不推）：回 (合併提交, [])；撞檔回 (None, 撞的檔)。"""
    def queue_merge_count(self, base: str, head: str) -> int:
        """base..head 第一親代上排隊器的合入提交數（訊息有「壓合自 」）。"""


class _Worktree:
    """worktree 的離開動作。不用 generator：排隊器換版交接時直接退出，generator 被回收會觸發 finally 把
    還在跑的測試的目錄刪掉；這個物件沒有終結動作，退出時什麼都不做。"""

    def __init__(self, repo: "GitRepo", path: str):
        self.repo, self.path = repo, path

    def __enter__(self) -> str:
        return self.path

    def __exit__(self, *a) -> None:
        self.repo._remove_worktree(self.path)


class GitRepo:
    regen_runs = regen_skips = 0          # 這個物件跑了／跳過幾次重產（背景疊單每份各算各的）
    PUSH_RETRY_DELAYS_S = (2, 4, 8, 16)   # 推 main 失敗後退避重試的間隔秒數：初次失敗後最多重試 4 次

    def __init__(self, remote: str, work_dir: str, main: str = "main",
                 branch_patterns: Sequence[str] = ("*",), timeout_s: float = 900,
                 fetch_timeout_s: float = 3600,
                 push_retry_sleep: Optional[Callable[[float], None]] = None):
        self.timeout_s = timeout_s
        self.fetch_timeout_s = fetch_timeout_s
        self.push_retry_sleep: Callable[[float], None] = push_retry_sleep or time.sleep
        self.remote = remote
        self.main = main
        self.patterns = list(branch_patterns) or ["*"]
        self.work_dir = os.path.abspath(work_dir)
        self.mirror = os.path.join(self.work_dir, "mirror.git")
        self.wt_root = os.path.join(self.work_dir, "wt")
        self.squashed_tips: frozenset = frozenset()    # 已合入（squash）的分支當時的尖端，由排隊器每輪更新
        self.old_tips: dict = {}                       # 還沒合的父卡 → 它歷來的尖端；只在同一次 stack 裡對排在它後面的子卡有效
        self.regen: Optional[RegenCfg] = None          # compose.regen；None＝舊行為
        self.sparse_exclude: List[str] = []            # git.sparse_exclude；空＝worktree 整份檢出
        self._regen_cache: Dict[tuple, Tuple[Optional[str], str]] = {}
        self.regen_log: List[str] = []                 # 最近一次重產的輸出（乾跑印用）
        self._init_locks()
        self._check_version()
        os.makedirs(self.work_dir, exist_ok=True)
        if not os.path.isdir(self.mirror):
            self._git("init", "--bare", "-q", self.mirror, cwd=self.work_dir)
        self._git("remote", "remove", "origin", check=False)
        self._git("remote", "add", "origin", remote)

    @classmethod
    def attach(cls, mirror: str, wt_root: str, timeout_s: float = 900) -> "GitRepo":
        """借用一個現成的 bare 鏡像（乾跑用）：不改它的 remote 設定、不 fetch；worktree 開在 wt_root（不在主行程的 wt 底下，
        主行程清 worktree 時不會動到）。只會往鏡像加物件（壓合／重產提交），不寫任何 ref。"""
        self = cls.__new__(cls)
        self.push_retry_sleep: Callable[[float], None] = time.sleep
        self.timeout_s, self.fetch_timeout_s = timeout_s, timeout_s
        self.remote, self.main, self.patterns = "", "main", ["*"]
        self.mirror = os.path.abspath(mirror)
        self.work_dir = os.path.abspath(wt_root)
        self.wt_root = os.path.join(self.work_dir, "wt")
        self.squashed_tips, self.old_tips = frozenset(), {}
        self.regen, self._regen_cache, self.regen_log = None, {}, []
        self._init_locks()
        self._check_version()
        os.makedirs(self.work_dir, exist_ok=True)
        return self

    def _init_locks(self) -> None:
        """背景疊單跟主執行緒共用鏡像：worktree 登記表與重產快取要排隊動。"""
        self._wt_lock = threading.Lock()
        self._regen_lock = threading.Lock()
        self.regen_dirs: set = set()                   # 正在重產的 worktree（磁碟清理不准動）

    def rev(self, rev: str) -> str:
        """提交名（sha、分支名、origin/xx）→ 完整 sha。"""
        for cand in (rev, f"refs/remotes/origin/{rev}"):
            r = self._git("rev-parse", "--verify", "-q", cand + "^{commit}", check=False)
            if r.returncode == 0 and r.stdout.strip():
                return r.stdout.strip()
        raise GitError(f"找不到提交：{rev}")

    def compose_dry(self, onto: str, branch: str, merge_base: Optional[str] = None) -> Dict[str, object]:
        """乾跑：把 branch 疊到 onto（可指定共同祖先），照 compose.regen 重產；不推任何 ref。"""
        onto, branch = self.rev(onto), self.rev(branch)
        mb = self.rev(merge_base) if merge_base else self._merge_base(branch, onto)
        res: Dict[str, object] = {"onto": onto, "branch": branch, "merge_base": mb, "conflicts": []}
        tree = self._merge_tree(onto, branch, mb)
        if tree is None:
            r = self._git(*self._attr(onto), "merge-tree", "--write-tree", "--name-only", "--no-messages",
                          f"--merge-base={mb}", onto, branch, check=False)
            res["conflicts"] = sorted({storable(x) for x in r.stdout.split("\n")[1:] if x.strip()})
            tree = self._resolve_generated(onto, branch, mb) if self.regen is not None else None
        if tree is None:
            res.update(ok=False, why="撞檔（不全在重產清單內）")
            return res
        when = self._out("log", "-1", "--format=%cI", branch)
        env = dict(_IDENT, GIT_AUTHOR_DATE=when, GIT_COMMITTER_DATE=when)
        sq = self._out("commit-tree", tree, "-p", onto, "-m", "乾跑：疊好\n", env=env)
        res.update(tree=tree, stacked=sq)
        if self.regen is None:
            res.update(ok=True, regen=False, changed=[], final=sq)
            return res
        new, why = self.regen_commit(sq, env)
        res["regen_log"] = list(self.regen_log)
        if why:
            res.update(ok=False, why=why, final=sq)
            return res
        changed = sorted(storable(f) for f in self._git("diff", "--name-only", "-z", sq, new).stdout.split("\0") if f) if new != sq else []
        res.update(ok=True, regen=new != sq, changed=changed, final=new,
                   stat=storable(self._out("-c", "core.quotepath=off", "show", "--stat", "--format=%H %s", new)) if new != sq else "")
        return res

    def commits_between(self, base: str, head: str) -> List[str]:
        """base 之後到 head 的提交（舊→新，只走第一親代）；讀不到回空。"""
        try:
            return self._git("rev-list", "--first-parent", "--reverse", f"{base}..{head}").stdout.split()
        except GitError:
            return []

    def commit_ids(self, sha: str, base: str) -> frozenset:
        """base 之外、sha 以內（不含合併提交）每個提交「只看加減的行」的指紋集合（git patch-id --stable，零行上下文）。
        重疊／解衝突時上下文會變、加減的行不變，所以指紋不變；內容真的改了、合併或拆提交就會不同。讀不到回空集合。"""
        try:
            log = self._git("log", "-p", "-U0", "--no-color", "--no-ext-diff", "--no-merges", f"{base}..{sha}").stdout
            if not log.strip():
                return frozenset()
            out = self._git("patch-id", "--stable", input=log, cwd=self.work_dir).stdout
            return frozenset(line.split()[0] for line in out.splitlines() if line.split())
        except GitError:
            return frozenset()

    def commit_files(self, sha: str) -> List[str]:
        """這個提交（相對第一親代）改了哪些檔；讀不到回空（呼叫端要把空當「不知道」）。"""
        try:
            return self._git("diff", "--name-only", f"{sha}^", sha).stdout.split("\n")[:-1] or \
                self._git("show", "--name-only", "--format=", sha).stdout.split()
        except GitError:
            return []

    def files_between(self, a: str, b: str) -> List[str]:
        """a 到 b 之間改了哪些檔；讀不到回空。"""
        try:
            return [x for x in self._git("diff", "--name-only", a, b).stdout.split("\n") if x]
        except GitError:
            return []

    def commit_subject(self, sha: str) -> str:
        try:
            return storable(self._git("log", "-1", "--format=%s", sha).stdout.strip()[:200])
        except GitError:
            return ""

    def commit_messages(self, base: str, head: str) -> str:
        """base..head 之間所有提交的完整訊息（讀不到回空字串）。"""
        try:
            return self._git("log", "--format=%B%x00", f"{base}..{head}").stdout
        except GitError:
            return ""

    def nongate_ids(self, sha: str, reg_dir: str) -> List[str]:
        """登記目錄（例如 tests/shops）裡 "gate": false 的檔名（不含 .json）；讀不到就回空（不擋也不放寬）。"""
        import json as _json
        out: List[str] = []
        try:
            names = self._git("ls-tree", "--name-only", sha, reg_dir.rstrip("/") + "/").stdout.split()
        except GitError:
            return out
        for n in names:
            if not n.endswith(".json"):
                continue
            try:
                d = _json.loads(self._git("show", f"{sha}:{n}").stdout)
            except (GitError, ValueError):
                continue
            if isinstance(d, dict) and d.get("gate") is False:
                out.append(os.path.basename(n)[:-5])
        return out

    # ---- 基礎 ----
    def _git(self, *args: str, cwd: Optional[str] = None, check: bool = True,
             env: Optional[dict] = None, input: Optional[str] = None,
             timeout: Optional[float] = None) -> subprocess.CompletedProcess:
        e = dict(os.environ)
        e.update({"GIT_TERMINAL_PROMPT": "0", "LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1"})
        if env:
            e.update(env)
        full = ["git"] + list(args)
        if cwd is None:
            full = ["git", "--git-dir", self.mirror] + list(args)
        # 自己一個行程群組＋逾時：卡住的 git（例如 ssh 等不到回應）整群殺掉，不會把主迴圈卡死
        t = self.timeout_s if timeout is None else timeout
        proc = subprocess.Popen(full, cwd=cwd, env=e, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, errors="surrogateescape",   # 非 UTF-8 的 diff 不丟例外、原位元組可再餵回 git
                                start_new_session=True)
        try:
            out, err = proc.communicate(input, timeout=t)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, 9)
            except OSError:
                pass
            proc.communicate()
            raise GitError(f"git {' '.join(args[:3])} 逾時（{t:.0f} 秒）")
        r = subprocess.CompletedProcess(full, proc.returncode, out, storable(err))   # stderr 只會進錯誤訊息
        if check and r.returncode != 0:
            raise GitError(f"git {' '.join(args[:3])} 失敗（{r.returncode}）：{r.stderr.strip()[:400]}")
        return r

    def _out(self, *args: str, **kw) -> str:
        return self._git(*args, **kw).stdout.strip()

    @staticmethod
    def _check_version() -> None:
        try:
            out = subprocess.run(["git", "--version"], capture_output=True, text=True).stdout
        except OSError as e:
            raise GitError(f"找不到 git：{e}")
        m = re.search(r"(\d+)\.(\d+)", out)
        if not m or (int(m.group(1)), int(m.group(2))) < MIN_GIT:
            raise GitError(f"git 版本太舊（需要 ≥ {MIN_GIT[0]}.{MIN_GIT[1]}）：{out.strip()}")

    @staticmethod
    def _git_at_least(major: int, minor: int) -> bool:
        try:
            out = subprocess.run(["git", "--version"], capture_output=True, text=True).stdout
        except OSError:
            return False
        m = re.search(r"(\d+)\.(\d+)", out)
        return bool(m) and (int(m.group(1)), int(m.group(2))) >= (major, minor)

    def _attr(self, commit: str) -> List[str]:
        """合併時的 .gitattributes 取自這個提交的樹（bare 鏡像預設不讀樹裡的 .gitattributes，union 之類的 merge 驅動不會生效，
        同一檔兩邊各附加幾列就被判撞檔）。需要 git ≥ 2.40；更舊的版本維持原行為。"""
        if getattr(self, "_attr_ok", None) is None:
            self._attr_ok = self._git_at_least(2, 40)
        return ["--attr-source=" + commit] if self._attr_ok else []

    def _has(self, sha: str) -> bool:
        return self._git("cat-file", "-e", sha + "^{commit}", check=False).returncode == 0

    def _merge_base(self, a: str, b: str) -> str:
        r = self._git("merge-base", a, b, check=False)
        if r.returncode != 0 or not r.stdout.strip():
            raise GitError("兩個提交沒有共同祖先")
        return r.stdout.strip().split()[0]

    def _merge_base_for(self, branch_sha: str, base_sha: str, extra=()) -> str:
        """分支跟 base 的共同祖先；疊卡的父卡被 squash 進 main 時，要改用「父卡的舊尖端」（squashed_tips）。
        squash 後 main 上只有一個內容相同的新提交，普通 merge-base 會退回父卡開出來之前，三方合併就把父卡的改動
        當成兩邊各改一次（子卡又動到同一處就撞檔）。做法：分支上、不在 base 裡的提交（新→舊）中，第一個是已合入分支的
        舊尖端的，就當共同祖先；沒有就照舊用 merge-base。"""
        tips = self.squashed_tips | frozenset(extra)        # extra：同一次疊裡，前面已疊進去的父卡歷來的尖端（只對這次的子卡有效）
        if tips:
            r = self._git("rev-list", "--topo-order", branch_sha, f"^{base_sha}", check=False)
            if r.returncode == 0:
                for c in r.stdout.split():
                    if c != branch_sha and c in tips:       # 分支自己的尖端不能當共同祖先，否則自己的改動全被當成「已在 main」而壓成空提交
                        return c
        return self._merge_base(branch_sha, base_sha)

    def _is_ancestor(self, a: str, b: str) -> bool:
        return self._git("merge-base", "--is-ancestor", a, b, check=False).returncode == 0

    def is_ancestor(self, a: str, b: str) -> bool:
        """a 是不是 b 的祖先（含相同）。找不到提交回 False。"""
        return self._has(a) and self._has(b) and self._is_ancestor(a, b)

    # ---- 讀 ----
    def fetch(self) -> None:
        self._git("fetch", "--prune", "--no-tags", "-q", "origin",
                  "+refs/heads/*:refs/remotes/origin/*", timeout=self.fetch_timeout_s)

    def mirror_info(self) -> Dict[str, object]:
        """鏡像現況（給診斷用）：存在嗎、有幾個遠端分支、物件庫大小。"""
        info: Dict[str, object] = {"path": self.mirror, "exists": os.path.isdir(self.mirror)}
        if info["exists"]:
            r = self._git("for-each-ref", "--format=x", "refs/remotes/origin", check=False)
            info["refs"] = len(r.stdout.split())
            c = self._git("count-objects", "-v", check=False).stdout
            m = re.search(r"size-pack: (\d+)", c)
            info["pack_kb"] = int(m.group(1)) if m else None
        return info

    def list_branches(self) -> Dict[str, str]:
        out = self._out("for-each-ref", "--format=%(refname:strip=3) %(objectname)", "refs/remotes/origin")
        res: Dict[str, str] = {}
        for line in out.splitlines():
            name, _, sha = line.partition(" ")
            if not name or name in ("HEAD", self.main):
                continue
            if any(fnmatch.fnmatchcase(name, p) for p in self.patterns):
                res[name] = sha
        return res

    def main_sha(self) -> str:
        r = self._git("rev-parse", "--verify", "-q", f"refs/remotes/origin/{self.main}", check=False)
        if r.returncode != 0:
            raise GitError(f"遠端沒有 {self.main}")
        return r.stdout.strip()

    def content_id(self, branch_sha: str, base_sha: str) -> str:
        """patch-id：只看加減的行，不看行號與上下文，所以重疊到新 main 不變。
        先把分支套到 base 上（三方合併），再取「base → 結果」的差：這樣父分支壓合進 main 之後，
        子分支相對 main 重算，父分支那段已在 main 裡、不會算進去，指紋與當初相對父分支時相同。
        套不上去（撞檔）時退回直接看 merge-base..分支 的差；這和不撞時的算法不同，同一份內容可能算出
        不同指紋，結果是放行失效、要重新確認——偏安全的方向。"""
        mb = self._merge_base_for(branch_sha, base_sha)
        tree = self._merge_tree(base_sha, branch_sha, mb)
        if tree is not None:
            diff = self._git("diff", "--no-color", "--no-ext-diff", base_sha, tree).stdout
        else:
            diff = self._git("diff", "--no-color", "--no-ext-diff", mb, branch_sha).stdout
        if not diff.strip():
            return EMPTY_ID
        r = self._git("patch-id", "--stable", input=diff, cwd=self.work_dir)
        pid = r.stdout.split()
        return pid[0] if pid else EMPTY_ID

    def changed_files(self, branch_sha: str, base_sha: str) -> List[str]:
        mb = self._merge_base(branch_sha, base_sha)
        out = self._git("diff", "--name-only", "-z", mb, branch_sha).stdout
        return sorted(storable(f) for f in out.split("\0") if f)

    # ---- 合併（不碰工作目錄） ----
    def _merge_tree(self, tip: str, branch_sha: str, mb: str) -> Optional[str]:
        """以 mb 為共同祖先，把 branch 的改動套到 tip 上；回傳結果 tree，撞檔回 None。"""
        r = self._git(*self._attr(tip), "merge-tree", "--write-tree", f"--merge-base={mb}", tip, branch_sha, check=False)
        if r.returncode == 0:
            return r.stdout.split()[0]
        if r.returncode == 1:
            return None
        raise GitError(f"merge-tree 失敗（{r.returncode}）：{r.stderr.strip()[:400]}")

    def conflicts_with(self, branch_sha: str, base_sha: str) -> bool:
        mb = self._merge_base_for(branch_sha, base_sha)
        if self._merge_tree(base_sha, branch_sha, mb) is not None:
            return False
        if self._retry_plain_base(base_sha, branch_sha, mb) is not None:
            return False
        if getattr(self, "regen", None) is not None and self._resolve_generated(base_sha, branch_sha, mb) is not None:
            return False                                   # 只撞在重產清單內的檔：合入時取 main 那邊再重產，不算撞檔
        return True

    def clean_merge_carry(self, approved_sha: str, head_sha: str, main_sha: str) -> Tuple[bool, str]:
        """舊放行能不能沿用到新頭（TOOL-MERGE-DAG「舊放行」）：三條都成立才回 (True, "clean_merge")——
        ①放行版本是新頭的祖先；②放行版本之後、不在 main 裡的每個新提交都是兩個父的 merge，其中一個父在 main 上；
        ③每個 merge 用 `git merge-tree` 重算（預設共同祖先、合併屬性取自第一個父），結果樹跟那個提交的樹逐位元相同
        （＝沒有手動解衝突、沒有夾帶改動）。任一條不成立回 (False, 原因)：not_ancestor／non_merge／
        not_main_merge／merge_conflict／tree_differs／git_error。"""
        try:
            if not self.is_ancestor(approved_sha, head_sha):
                return False, "not_ancestor"
            new = self._git("rev-list", "--parents", head_sha, "--not", approved_sha, main_sha).stdout.split("\n")
            for line in new:
                parts = line.split()
                if not parts:
                    continue
                c, parents = parts[0], parts[1:]
                if len(parents) != 2:
                    return False, f"non_merge {c[:12]}"
                if not any(self.is_ancestor(p, main_sha) for p in parents):
                    return False, f"not_main_merge {c[:12]}"
                r = self._git(*self._attr(parents[0]), "merge-tree", "--write-tree", parents[0], parents[1], check=False)
                if r.returncode == 1:
                    return False, f"merge_conflict {c[:12]}"
                if r.returncode != 0:
                    return False, f"git_error {c[:12]}"
                if r.stdout.split()[0] != self._out("rev-parse", f"{c}^{{tree}}"):
                    return False, f"tree_differs {c[:12]}"
            return True, "clean_merge"
        except GitError as e:
            return False, f"git_error {str(e)[:80]}"

    def conflict_files(self, branch_sha: str, base_sha: str) -> List[str]:
        """撞哪些檔（跟 conflicts_with 用同一個共同祖先；重產清單內的檔合入時會自動處理，不列）。不撞回空。"""
        mb = self._merge_base_for(branch_sha, base_sha)
        r = self._git(*self._attr(base_sha), "-c", "core.quotepath=off", "merge-tree", "--write-tree", "--name-only",
                      "--no-messages", f"--merge-base={mb}", base_sha, branch_sha, check=False)
        if r.returncode != 1:
            return []
        files = sorted({x for x in r.stdout.split("\n")[1:] if x.strip()})
        return [storable(f) for f in files if not self._in_regen_paths(f)] or [storable(f) for f in files]

    def _retry_plain_base(self, tip: str, branch_sha: str, used_mb: str) -> Optional[str]:
        """squashed_tips 挑出的共同祖先只對「疊卡的父被 squash」才對；分支歷史裡剛好有已合入分支的舊尖端
        （例如退版後又疊回來的卡，歷史含退版提交）時，拿它當祖先會把 main 之後的改動算成雙邊修改而誤判撞檔
        （某張疊卡連退四次）。這種情況再用普通 merge-base 算一次，乾淨就不算撞檔。"""
        plain = self._merge_base(branch_sha, tip)
        if plain == used_mb:
            return None
        return self._merge_tree(tip, branch_sha, plain)

    def remote_branch_sha(self, branch: str) -> Optional[str]:
        return self._ref_sha(branch)

    def _ref_sha(self, branch: str) -> Optional[str]:
        r = self._git("rev-parse", "--verify", "-q", f"refs/remotes/origin/{branch}^{{commit}}", check=False)
        return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else None

    def _probe(self, target: str, branch_sha: str):
        """把 branch 合進 target 試試看（不寫任何 ref）。回傳 (全部已包含, 差異檔清單)。
        已包含＝無衝突、而且合出來的 tree 跟 target 的 tree 完全相同（也就是合了什麼都不變）。"""
        ttree = self._out("rev-parse", f"{target}^{{tree}}")
        r = self._git(*self._attr(target), "merge-tree", "--write-tree", "--name-only", "--no-messages", target, branch_sha, check=False)
        if r.returncode not in (0, 1):                     # 例如沒有共同祖先：直接比兩邊的檔案
            out = self._git("diff", "--name-only", "-z", target, branch_sha).stdout
            return False, sorted(f for f in out.split("\0") if f)
        lines = r.stdout.split("\n")
        tree, conflicts = lines[0].strip(), [x for x in lines[1:] if x.strip()]
        if r.returncode == 0 and tree == ttree:
            return True, []
        out = self._git("diff", "--name-only", "-z", ttree, tree).stdout
        files = {f for f in out.split("\0") if f} | set(conflicts)
        return False, sorted(files)

    HISTORY_DEPTH = 200      # 逐檔比內容時，往 main 歷史回查同一檔的版本數上限

    def _blob(self, rev: str, path: str) -> Optional[str]:
        """ rev 這個提交裡 path 的內容指紋；沒有這個檔回 None。"""
        r = self._git("rev-parse", "--verify", "-q", f"{rev}:{path}", check=False)
        return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else None

    def _still_missing(self, files: List[str], branch_sha: str, targets: Sequence[str], main_sha: str) -> List[str]:
        """逐檔比內容：分支上的這個檔，符合下列任一條就算「沒漏」，其餘才算缺的。
        ①內容等於任一目標（main 現在的版本、接手卡分支的版本）；②等於 merge-base..main 之間該檔的某一版（最多回查 HISTORY_DEPTH 版，
        代表分支開出後 main 已經走過這一版）。分支沒有這個檔（刪掉）時，只有目標也沒有才算沒漏。"""
        try:
            base = self._merge_base(branch_sha, main_sha)
        except GitError:
            base = None                                    # 沒有共同祖先：不回查歷史，除了目標相同的都當缺
        left = []
        for f in files:
            try:
                mine = self._blob(branch_sha, f)
                if any(self._blob(t, f) == mine for t in targets):
                    continue
                if mine is not None and base is not None:
                    # 只認分支開出來「之後」main 才出現的版本；還原成開分支之前的舊版不算已走過
                    hist = self._git("log", f"-n{self.HISTORY_DEPTH}", "--format=%H", f"{base}..{main_sha}", "--", f, check=False).stdout
                    if any(self._blob(c, f) == mine for c in hist.split()):
                        continue
            except GitError:
                pass                                       # 查不出來就當缺：寧可誤擋不可誤放
            left.append(f)
        return left

    def drop_check(self, branch: str, superseded_by: Optional[str] = None, max_files: int = 20) -> Dict[str, object]:
        """放棄防呆：這條分支的改動，是不是已經全部在目標（取代它的分支頭；沒有或已不存在就是 main）裡。
        先看「合進去之後有沒有變」；有變的檔再逐檔比內容（見 _still_missing），內容 main 已有或已走過的不算缺。
        寧可誤擋不可誤放。"""
        main_sha = self.main_sha()
        bsha = self._ref_sha(branch)
        tsha = self._ref_sha(superseded_by) if superseded_by else None
        target = superseded_by if tsha else self.main
        res: Dict[str, object] = {"branch": branch, "target": target, "branch_sha": bsha,
                                  "target_sha": tsha or main_sha, "main_sha": main_sha}
        if bsha is None:                                   # 分支已不存在：沒有東西會遺失
            res.update(unmerged=False, covered=True, missing_count=0, missing_files=[])
            return res
        in_main, main_files = self._probe(main_sha, bsha)
        if not in_main:
            main_files = self._still_missing(main_files, bsha, [main_sha], main_sha)
            in_main = not main_files
        res["unmerged"] = not in_main
        if tsha is None:
            covered, files = in_main, main_files
        else:
            covered, files = self._probe(tsha, bsha)
            if not covered:
                files = self._still_missing(files, bsha, [tsha, main_sha], main_sha)
                covered = not files
        res.update(covered=covered, missing_count=len(files), missing_files=[storable(f) for f in files[:max_files]])
        return res

    def stack(self, base_sha: str, items: List[Tuple[str, str]]) -> StackResult:
        """前提（呼叫端負責）：堆疊分支的父分支要排在子之前、也在 items 裡，或已合入 base。
        父不在 items 裡又還沒合入時，子會連父的改動一起壓進來。"""
        tip = base_sha
        kept: List[int] = []
        prefixes: List[str] = []
        kept_heads: List[str] = []
        empty: List[int] = []
        failed: Dict[int, str] = {}
        regen: Dict[int, str] = {}
        chain_old: set = set()                     # 前面已疊進去的項目歷來的尖端（疊卡：父卡舊尖端）
        for i, (_name, b) in enumerate(items):
            # 已疊進去而且是這條祖先的分支（堆疊的父）：以最新的那個當共同祖先
            mb = None
            for c in (k for k in kept_heads if self._is_ancestor(k, b)):
                if mb is None or self._is_ancestor(mb, c):
                    mb = c
            if mb is None:
                mb = self._merge_base_for(b, tip, chain_old)
            tree = self._merge_tree(tip, b, mb)
            if tree is None:
                tree = self._retry_plain_base(tip, b, mb)     # 用「已合入分支舊尖端」當共同祖先算出撞檔時，再用普通 merge-base 算一次
            if tree is None and getattr(self, "regen", None) is not None:
                tree = self._resolve_generated(tip, b, mb)    # 撞檔全在重產清單內：取 main 那邊，等下重產
            if tree is None:
                continue
            tip_tree = self._out("rev-parse", f"{tip}^{{tree}}")
            if tree == tip_tree:                         # 壓出來什麼都沒變：可能共同祖先挑錯（把自己的改動當成已在 main），改用普通 merge-base 再算
                alt = self._retry_plain_base(tip, b, mb)
                if alt is not None and alt != tip_tree:
                    tree = alt
                else:
                    empty.append(i)                      # 真的是空的：不疊（呼叫端要擋，不准標已合入）
                    continue
            chain_old |= set(self.old_tips.get(_name, ()))
            subject = self._out("log", "-1", "--format=%s", b) or "squash"
            when = self._out("log", "-1", "--format=%cI", b)
            env = dict(_IDENT, GIT_AUTHOR_DATE=when, GIT_COMMITTER_DATE=when)
            msg = f"{subject}\n\n壓合自 {b[:12]}\n"
            sq = self._out("commit-tree", tree, "-p", tip, "-m", msg, env=env)
            if getattr(self, "regen", None) is not None:
                if self._docs_only(tip, sq):
                    self.regen_skips += 1
                    log.info("JET_REGEN_SKIP sha=%s why=docs_only", sq[:9])
                    new_tip, why = sq, ""
                else:
                    new_tip, why = self.regen_commit(sq, env)
                if why:
                    failed[i] = why
                    continue
                if new_tip != sq:
                    regen[i] = new_tip
                sq = new_tip
            tip = sq
            kept.append(i)
            prefixes.append(tip)
            kept_heads.append(b)
        return StackResult(kept, prefixes, empty, failed, regen)

    # ---- 重產（compose.regen） ----
    def _docs_only(self, prev: str, sha: str) -> bool:
        """sha 相對前一個尖端只改文件（docs/ 底下或 .md），而且沒碰重產清單：前一個尖端已經重產一致，不用再跑。"""
        files = [f for f in self._git("diff", "--name-only", "--no-renames", "-z", prev, sha).stdout.split("\0") if f]
        return bool(files) and all((f.startswith("docs/") or f.endswith(".md")) and not self._in_regen_paths(f) for f in files)

    def carry_docs(self, old_base: str, tip: str, new_base: str) -> Optional[str]:
        """疊在 old_base 上算好的 tip（壓合，可能再加重產），改接到 new_base 上；回新尖端，不能接回 None（呼叫端重算）。
        只有兩個底之間的總差異是純文件（_docs_only）才接：重產結果不受影響，不用再跑。
        訊息、作者、時間照原提交，所以接出來跟在新底上從頭疊一次一樣。只建物件，不動 ref、不開 worktree。"""
        if not self.is_ancestor(old_base, new_base) or not self._docs_only(old_base, new_base):
            return None
        base_tree = prev_tree = self._out("rev-parse", f"{new_base}^{{tree}}")
        new = new_base
        for line in self._out("rev-list", "--reverse", "--topo-order", "--parents", tip, f"^{old_base}").splitlines():
            c, *parents = line.split()
            if len(parents) != 1:
                return None
            tree = self._merge_tree(new, c, parents[0])
            if tree is None or tree == prev_tree:          # 撞檔，或這筆的內容新底已經有了：重算才知道該怎麼退
                return None
            keys = ("AUTHOR_NAME", "AUTHOR_EMAIL", "AUTHOR_DATE", "COMMITTER_NAME", "COMMITTER_EMAIL", "COMMITTER_DATE")
            who = self._git("log", "-1", "--format=%an%x00%ae%x00%aI%x00%cn%x00%ce%x00%cI", c).stdout.rstrip("\n").split("\0")
            msg = self._git("cat-file", "commit", c).stdout.partition("\n\n")[2]
            new = self._out("commit-tree", tree, "-p", new, input=msg, env={"GIT_" + k: v for k, v in zip(keys, who)})
            prev_tree = tree
        return None if prev_tree == base_tree else new

    def _in_regen_paths(self, f: str) -> bool:
        rc = getattr(self, "regen", None)
        return rc is not None and f in rc.paths

    def _resolve_generated(self, tip: str, branch_sha: str, mb: str) -> Optional[str]:
        """merge-tree 撞檔時：撞的檔全在重產清單內，就把這些檔換成 tip（main 那邊）的內容，回傳 tree；有一個在清單外回 None。"""
        r = self._git(*self._attr(tip), "merge-tree", "--write-tree", "--name-only", "--no-messages",
                      f"--merge-base={mb}", tip, branch_sha, check=False)
        if r.returncode != 1:
            return None
        lines = r.stdout.split("\n")
        tree, files = lines[0].strip(), sorted({x for x in lines[1:] if x.strip()})
        if not files or not all(self._in_regen_paths(f) for f in files):
            return None
        idx = os.path.join(self.work_dir, f"regen_idx_{uuid.uuid4().hex[:8]}")
        env = {"GIT_INDEX_FILE": idx}
        try:
            self._git("read-tree", tree, env=env)
            for f in files:
                blob = self._blob(tip, f)
                if blob is None:
                    self._git("update-index", "--force-remove", "--", f, env=env)
                else:
                    mode = self._out("ls-tree", tip, "--", f).split()[0]
                    self._git("update-index", "--add", "--cacheinfo", f"{mode},{blob},{f}", env=env)
            return self._out("write-tree", env=env)
        finally:
            if os.path.exists(idx):
                os.remove(idx)

    def regen_commit(self, sha: str, env: Optional[Dict[str, str]] = None) -> Tuple[str, str]:
        """在 sha 的 worktree 跑重產。回傳 (新尖端, 退回原因)：沒變動回 (sha, "")；有變動且全在清單內回 (重產提交, "")；
        失敗或改到清單外回 (sha, 原因)。同一輸入結果固定（提交者、時間跟著壓合提交），所以有快取。"""
        rc = getattr(self, "regen", None)
        if rc is None:
            return sha, ""
        key = (sha, tuple(rc.cmd), tuple(rc.paths), rc.message)
        with self._regen_lock:
            hit = self._regen_cache.get(key)
        if hit is not None:
            return (hit[0] or sha), hit[1]
        self.regen_runs += 1
        if env is None:
            when = self._out("log", "-1", "--format=%cI", sha)
            env = dict(_IDENT, GIT_AUTHOR_DATE=when, GIT_COMMITTER_DATE=when)
        new, why = sha, ""
        with self.worktree(sha) as wt, self._regen_dir(wt):
            try:
                p = subprocess.run(list(rc.cmd), cwd=wt, capture_output=True, text=True, timeout=rc.timeout_s,
                                   start_new_session=True)
                out = (p.stdout or "") + (p.stderr or "")
                code = p.returncode
            except subprocess.TimeoutExpired:
                out, code = f"逾時（{rc.timeout_s:.0f} 秒）", -1
            except OSError as e:
                out, code = str(e), -1
            self.regen_log = out.splitlines()
            if code != 0:
                last = next((l for l in reversed(self.regen_log) if l.strip()), f"rc={code}")
                why = f"重產失敗：{last.strip()[:300]}"
            else:
                st = self._git("status", "--porcelain=v1", "-z", "--untracked-files=all", cwd=wt).stdout
                changed = sorted({e[3:] for e in st.split("\0") if len(e) > 3 and e[2] == " "})
                outside = [f for f in changed if not self._in_regen_paths(f)]
                if outside:
                    why = "重產改到清單外的檔：" + storable("、".join(outside[:5]))
                elif changed:
                    self._git("add", "-A", "--", *changed, cwd=wt)
                    tree = self._out("write-tree", cwd=wt)
                    new = self._out("commit-tree", tree, "-p", sha, "-m", rc.message + "\n", env=env)
        with self._regen_lock:
            self._regen_cache[key] = (new, why)
            if len(self._regen_cache) > 256:
                self._regen_cache.pop(next(iter(self._regen_cache)))
        return new, why

    @contextlib.contextmanager
    def _regen_dir(self, path: str) -> Iterator[None]:
        self.regen_dirs.add(path)                          # 就地改：背景用的是淺拷貝，主執行緒要看得到
        try:
            yield
        finally:
            self.regen_dirs.discard(path)

    # ---- worktree ----
    def worktree(self, sha: str) -> "_Worktree":
        if not self._has(sha):
            raise GitError(f"副本裡沒有這個提交：{sha[:12]}")
        os.makedirs(self.wt_root, exist_ok=True)
        path = os.path.join(self.wt_root, uuid.uuid4().hex[:12])
        with self._wt_lock:                                # 只鎖登記；檢出檔案很久，放在鎖外面，主執行緒跟背景疊單不互等
            self._git("worktree", "add", "--detach", "--no-checkout", "-q", path, sha)
        try:
            if not self.sparse_exclude:
                self._git("reset", "-q", "--hard", cwd=path)       # worktree add 自己檢出時也是跑這個
                return _Worktree(self, path)
            pats = ["/*"] + ["!/%s/" % d.strip("/") for d in self.sparse_exclude]
            self._git("sparse-checkout", "set", "--no-cone", *pats, cwd=path)
            self._git("checkout", "-q", "--detach", sha, cwd=path)
            return _Worktree(self, path)
        except BaseException:
            self._remove_worktree(path)                    # 檢出一半失敗（例如碟滿）：不留半棵
            raise

    def adopt_worktree(self, path: str) -> "_Worktree":
        """接管上一代留下、測試還在用的 worktree（之後離開時照常清掉）。"""
        return _Worktree(self, path)

    def worktree_exists(self, path: str) -> bool:
        p = os.path.abspath(path)
        return p.startswith(self.wt_root + os.sep) and os.path.isdir(p)

    def _remove_worktree(self, path: str) -> None:
        shutil.rmtree(path, ignore_errors=True)            # 刪檔很久，放在鎖外面；登記交給 prune 清
        with self._wt_lock:
            self._git("worktree", "prune", check=False)

    def cleanup_worktrees(self, keep: Sequence[str] = ()) -> int:
        """啟動時清掉上次當掉留下的 worktree，回傳清掉幾個。keep＝被接管的工作還在用的目錄，不動。"""
        n = 0
        keep_set = {os.path.abspath(k) for k in keep}
        if os.path.isdir(self.wt_root):
            for d in os.listdir(self.wt_root):
                if os.path.abspath(os.path.join(self.wt_root, d)) in keep_set:
                    continue
                shutil.rmtree(os.path.join(self.wt_root, d), ignore_errors=True)
                n += 1
        with self._wt_lock:
            self._git("worktree", "prune", check=False)
        return n

    # ---- 測試工作分支（jetjob）----
    def list_refs(self, pattern: str) -> Dict[str, str]:
        """符合樣式的遠端分支 → sha（不受 branch_patterns 限制）。"""
        out = self._out("for-each-ref", "--format=%(refname:strip=3) %(objectname)", "refs/remotes/origin")
        res: Dict[str, str] = {}
        for line in out.splitlines():
            name, _, sha = line.partition(" ")
            if name and fnmatch.fnmatchcase(name, pattern):
                res[name] = sha
        return res

    def show_file(self, sha: str, path: str, limit: int = 1 << 20) -> Optional[str]:
        r = self._git("show", f"{sha}:{path}", check=False)
        if r.returncode != 0 or len(r.stdout) > limit:
            return None
        return storable(r.stdout)

    def write_files(self, branch: str, files: Dict[str, bytes], message: str, tries: int = 4) -> str:
        """把檔案加進（或覆蓋到）某個分支、推上去；分支不存在就新開。不 force：被搶先就重抓重做。回傳新提交。"""
        import tempfile
        if branch == self.main:
            raise GitError("不准寫 main")
        last = None
        for _ in range(tries):
            self._git("fetch", "-q", "--no-tags", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}", check=False)
            parent = self._git("rev-parse", "--verify", "-q", f"refs/remotes/origin/{branch}", check=False).stdout.strip() or None
            with tempfile.TemporaryDirectory() as td:
                env = {"GIT_INDEX_FILE": os.path.join(td, "index")}
                if parent:
                    self._git("read-tree", parent, env=env)
                for i, (path, data) in enumerate(sorted(files.items())):
                    fp = os.path.join(td, f"b{i}")
                    with open(fp, "wb") as f:
                        f.write(data)
                    blob = self._out("hash-object", "-w", fp)
                    self._git("update-index", "--add", "--cacheinfo", f"100644,{blob},{path}", env=env)
                tree = self._out("write-tree", env=env)
            args = ["commit-tree", tree, "-m", message] + (["-p", parent] if parent else [])
            sha = self._out(*args, env=dict(_IDENT))
            r = self._git("push", "-q", "origin", f"{sha}:refs/heads/{branch}", check=False)
            if r.returncode == 0:
                self._git("update-ref", f"refs/remotes/origin/{branch}", sha)
                return sha
            last = r.stderr.strip()[:300]
        raise GitError(f"寫 {branch} 失敗：{last}")

    # ---- 唯二的寫入 ----
    def _remote_sha(self, branch: str) -> Optional[str]:
        out = self._out("ls-remote", "origin", f"refs/heads/{branch}")
        for line in out.splitlines():
            sha, _, ref = line.partition("\t")
            if ref == f"refs/heads/{branch}":
                return sha
        return None

    def _wait_push_retry(self, seconds: float) -> None:
        """推 main 重試前的等待；正式環境是 time.sleep，測試可注入假函式不用真等。"""
        fn = getattr(self, "push_retry_sleep", None) or time.sleep
        fn(seconds)

    def branch_sha(self, branch: str) -> Optional[str]:
        return self._remote_sha(branch)

    def push_branch_ff(self, sha: str, branch: str, expect: str) -> None:
        if branch == self.main:
            raise GitError("push_branch_ff 不准用在主線（主線走 fast_forward_main）")
        if not self._has(sha):
            raise GitError(f"副本裡沒有這個提交：{sha[:12]}")
        cur = self._remote_sha(branch)
        if cur != expect:
            raise GitError(f"遠端 {branch} 已經是 {str(cur)[:12]}，不是預期的 {expect[:12]}")
        if not self._has(expect):
            self._git("fetch", "-q", "origin", f"refs/heads/{branch}", check=False)
        if self._git("merge-base", "--is-ancestor", expect, sha, check=False).returncode != 0:
            raise GitError(f"{sha[:12]} 不是 {branch} 現頭 {expect[:12]} 的後代，不是快轉")
        # 不帶任何 force：就算中間被別人動過，非快轉會被遠端拒絕
        r = self._git("push", "-q", "origin", f"{sha}:refs/heads/{branch}", check=False)
        if r.returncode != 0:
            raise GitError(f"推 {branch} 失敗：{r.stderr.strip()[:300]}")

    def fast_forward_main(self, sha: str, expect_main: str) -> None:
        if not self._has(sha):
            raise GitError(f"副本裡沒有這個提交：{sha[:12]}")
        cur = self._remote_sha(self.main)
        if cur != expect_main:
            raise MainMoved(f"遠端 {self.main} 已經是 {str(cur)[:12]}，不是預期的 {expect_main[:12]}")
        if self._git("merge-base", "--is-ancestor", expect_main, sha, check=False).returncode != 0:
            raise GitError("這個提交不是預期 main 的後代，不是快轉")
        # 不帶任何 force：就算中間被別人動過，非快轉會被遠端拒絕。
        # 推失敗（遠端 fatal／網路錯誤）先查遠端 main 有沒有動：沒動就退避重試
        # （初次失敗後最多重試 4 次，間隔 2、4、8、16 秒），四次都失敗才丟原錯誤；
        # 遠端已經動了就照舊 MainMoved、不重試。
        last_err = ""
        for attempt in range(len(self.PUSH_RETRY_DELAYS_S) + 1):
            r = self._git("push", "-q", "origin", f"{sha}:refs/heads/{self.main}", check=False)
            if r.returncode == 0:
                self._git("update-ref", f"refs/remotes/origin/{self.main}", sha)
                return
            last_err = r.stderr.strip()[:300]
            try:
                now = self._remote_sha(self.main)
            except GitError:
                now = expect_main       # 查不到遠端時不誤判 MainMoved；真的被動過，下一輪不帶 force 的 push 也會被拒絕再查
            if now != expect_main:
                raise MainMoved(f"推送時 {self.main} 已被動過：{r.stderr.strip()[:200]}")
            if attempt >= len(self.PUSH_RETRY_DELAYS_S):
                break
            self._wait_push_retry(self.PUSH_RETRY_DELAYS_S[attempt])
        raise GitError(f"推 main 失敗：{last_err}")

    def create_branch(self, sha: str, branch: str) -> None:
        if branch == self.main:
            raise GitError("create_branch 不准用在主線")
        if not self._has(sha):
            raise GitError(f"副本裡沒有這個提交：{sha[:12]}")
        if self._remote_sha(branch) is not None:
            raise GitError(f"遠端已經有 {branch}，不重建（要走快轉）")
        r = self._git("push", "-q", "origin", f"{sha}:refs/heads/{branch}", check=False)   # 新分支：不帶 force
        if r.returncode != 0:
            raise GitError(f"建 {branch} 失敗：{r.stderr.strip()[:300]}")

    def back_merge(self, src_sha: str, main_sha: str) -> Tuple[Optional[str], List[str]]:
        r = self._git(*self._attr(main_sha), "merge-tree", "--write-tree", main_sha, src_sha, check=False)
        if r.returncode == 1:
            r2 = self._git(*self._attr(main_sha), "-c", "core.quotepath=off", "merge-tree", "--write-tree", "--name-only",
                           "--no-messages", main_sha, src_sha, check=False)
            files = sorted({storable(x) for x in r2.stdout.split("\n")[1:] if x.strip()})
            return None, files or ["?"]
        if r.returncode != 0:
            raise GitError(f"merge-tree 失敗（{r.returncode}）：{r.stderr.strip()[:400]}")
        tree = r.stdout.split()[0]
        when = self._out("log", "-1", "--format=%cI", main_sha)
        env = dict(_IDENT, GIT_AUTHOR_DATE=when, GIT_COMMITTER_DATE=when)
        msg = f"回流：staging {src_sha[:12]} 合回 main（--no-ff）\n"
        return self._out("commit-tree", tree, "-p", main_sha, "-p", src_sha, "-m", msg, env=env), []

    def queue_merge_count(self, base: str, head: str) -> int:
        try:
            out = self._git("log", "--first-parent", "--format=%B%x00", f"{base}..{head}").stdout
        except GitError:
            return 0
        return sum(1 for m in out.split("\0") if "壓合自 " in m)

    def delete_branch(self, name: str, expect_sha: str) -> None:
        if name == self.main:
            raise GitError("不准刪 main")
        r = self._git("push", "-q", f"--force-with-lease=refs/heads/{name}:{expect_sha}",
                      "origin", f":refs/heads/{name}", check=False)
        if r.returncode != 0:
            cur = self._remote_sha(name)
            if cur is None:
                return  # 已經不在了
            if cur != expect_sha:
                raise StaleBranch(f"分支 {name} 已有新提交（{cur[:12]}），沒刪")
            raise GitError(f"刪分支失敗：{r.stderr.strip()[:300]}")
        self._git("update-ref", "-d", f"refs/remotes/origin/{name}", check=False)

