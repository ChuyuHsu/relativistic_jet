"""假的 Repo／Executor：不碰 git、不開行程，用來測調度邏輯。

世界模型：每條分支有「會讓哪些測試項目紅」；疊起來的提交 sha＝"main:名稱+名稱…"，
紅項＝main 本來紅的＋所有成員的紅項。"""
import os
import contextlib
from jet.executor import JobResult
from jet.gitops import MainMoved, StackResult


class FakeRepo:
    def __init__(self):
        self.main = "m0"
        self.main_red = set()
        self.branches = {}      # name → {"sha","reds","files","conflict_main","conflict_with"}
        self.deleted = []
        self.main_files = {}    # main sha → 該次更動的檔案（給純文件判斷）
        self.merged = {}
        self.ff_log = []
        self.drop_res = {}      # 分支 → drop_check 回傳（或要丟的例外）
        self.drop_calls = []
        self.broken = set()     # (父 head, 子 head)：父不是子的祖先（子沒重新接上）
        self.remote_heads = {}  # 分支 → 遠端現在的頭（蓋掉 branches 裡的 sha，模擬「掃描後又被推新頭」）
        self.local_heads = {}   # 分支 → 本機副本的頭（remote_branch_sha 回的）；沒設的分支照舊跟遠端頭一致
        self.branch_sha_calls = []   # branch_sha 被叫的分支名（上網問遠端的次數記錄）
        self.wip_by_base = {}   # queue_merge_count 依 base 回的數（沒設的 base 用 wip_n）
        self.worktree_calls = 0        # worktree() 被叫的次數（檢出次數）
        self.staging = None     # TOOL-STAGING-BRANCH：遠端 staging 頭（None＝還沒建）；push_log_staging 記快轉推
        self.push_log_staging = []
        self.stable = None      # TOOL-STAGING-CYCLE：遠端 stable 頭（None＝沒有）；push_log 記所有快轉推
        self.push_log = []
        self.created = []
        self.wip_n = 0          # queue_merge_count 回的數
        self.bm_conflict = []   # back_merge 要撞的檔
        self.bm_log = []

    def add(self, name, reds=(), gate_reds=(), sha=None, files=("src/a.py",), conflict_main=False,
            conflict_with=(), fixes=()):
        self.branches[name] = dict(sha=sha or f"{name}-1", reds=set(reds), gate_reds=set(gate_reds), fixes=set(fixes),
                                   files=list(files),
                                   conflict_main=conflict_main, conflict_with=set(conflict_with))

    def push_new(self, name, reds=(), gate_reds=(), **kw):
        old = self.branches[name]["sha"]
        n = int(old.rsplit("-", 1)[1]) + 1
        kw.setdefault("files", self.branches[name]["files"])
        self.add(name, reds, gate_reds, sha=f"{name}-{n}", **kw)

    # --- Repo 介面 ---
    def drop_check(self, branch, superseded_by=None):
        self.drop_calls.append((branch, superseded_by))
        r = self.drop_res.get(branch)
        if isinstance(r, Exception):
            raise r
        if r is None:
            return dict(branch=branch, target=superseded_by or "main", branch_sha=None, target_sha=self.main,
                        main_sha=self.main, unmerged=False, covered=True, missing_count=0, missing_files=[])
        return dict(r, main_sha=self.main)

    def fetch(self): pass
    def remote_branch_sha(self, branch):
        """本機副本的頭：local_heads 有設就用它（模擬副本舊了），否則照舊跟遠端頭一致。"""
        if branch in self.local_heads:
            return self.local_heads[branch]
        if branch in self.remote_heads:
            return self.remote_heads[branch]
        if branch == "staging":
            return self.staging
        if branch == "stable":
            return self.stable
        b = self.branches.get(branch)
        return b["sha"] if b else None

    def push_branch_ff(self, sha, branch, expect):
        """假 staging／stable 快轉：遠端頭必須還是 expect，不對就丟 MainMoved（模擬真 gitops 的守門）。"""
        if branch == "staging":
            if self.staging != expect:
                raise MainMoved()
            self.staging = sha
            self.push_log_staging.append((sha, branch, expect))
            self.push_log.append((sha, branch, expect))
            return
        if branch == "stable":
            if self.stable != expect:
                raise MainMoved()
            self.stable = sha
            self.push_log.append((sha, branch, expect))
            return
        raise Exception(f"FakeRepo 不支援推 {branch}")

    def branch_sha(self, branch):
        """上網問遠端現在的頭（跟本機副本 local_heads 無關）。"""
        self.branch_sha_calls.append(branch)
        if branch in self.remote_heads:
            return self.remote_heads[branch]
        if branch == "stable":
            return self.stable
        if branch == "staging":
            return self.staging
        b = self.branches.get(branch)
        return b["sha"] if b else None

    def create_branch(self, sha, branch):
        assert branch == "staging" and self.staging is None, "假 repo 只建 staging、而且只能建一次"
        self.staging = sha
        self.created.append((sha, branch))
        self.push_log.append((sha, branch, None))

    def back_merge(self, src, main):
        self.bm_log.append((src, main))
        if self.bm_conflict:
            return None, list(self.bm_conflict)
        return f"{main}~bm", []

    def queue_merge_count(self, base, head):
        return self.wip_by_base.get(base, self.wip_n)

    def commits_between(self, base, head):
        return []
    def list_branches(self): return {n: b["sha"] for n, b in self.branches.items()}
    def main_sha(self): return self.main

    def _by_sha(self, sha):
        for n, b in self.branches.items():
            if b["sha"] == sha:
                return n, b
        raise KeyError(sha)

    def content_id(self, sha, base):
        n, b = self._by_sha(sha)
        return f"{n}:{sorted(b['reds'])}:{sorted(b['gate_reds'])}:{b['files']}"

    def commit_files(self, sha):
        """這個提交改了哪些檔：main 推進時的 main_files、分支／已合入分支的 files；認不得的回空（呼叫端當「不知道」）。"""
        if sha in self.main_files:
            return list(self.main_files[sha])
        for pool in (self.branches, self.merged):
            for b in pool.values():
                if b["sha"] == sha:
                    return list(b["files"])
        return []

    def changed_files(self, sha, base):
        if sha in self.main_files or sha == self.main:
            return list(self.main_files.get(sha, []))
        return self._by_sha(sha)[1]["files"]

    def conflicts_with(self, sha, base):
        return self._by_sha(sha)[1]["conflict_main"]

    def conflict_files(self, sha, base):
        n, b = self._by_sha(sha)
        return sorted(b["files"]) if b["conflict_main"] else []

    def stack(self, base, items):
        kept, names = [], []
        for i, (n, sha) in enumerate(items):
            b = self.branches[n]
            if any(m in b["conflict_with"] or n in self.branches[m]["conflict_with"] for m in names):
                continue
            kept.append(i); names.append(n)
        return StackResult(kept, [f"{base}>" + "+".join(names[:k + 1]) for k in range(len(names))])

    @contextlib.contextmanager
    def worktree(self, sha):
        self.worktree_calls += 1
        yield sha

    def stack_names_of(self, sha):
        return sha.rsplit('>', 1)[1].split('+') if '>' in sha else []

    def is_ancestor(self, a, b):
        if ">" not in a and ">" not in b and a != b:
            return (a, b) not in self.broken               # 分支提交之間：預設是祖先，除非測試說不是
        return b == a or b.startswith(a + ">")

    def fast_forward_main(self, sha, expect_main):
        if self.main != expect_main:
            raise MainMoved()
        self.main = sha
        self.ff_log.append(sha)

    def delete_branch(self, name, expect_sha):
        self.deleted.append(name)
        self.merged[name] = self.branches.pop(name)

    # --- 世界：某提交的紅項（layer＝selftest 時不含 gate_reds）---
    def reds_of(self, sha, layer="gate"):
        if ">" not in sha:
            return set(self.main_red)
        base, names = sha.rsplit(">", 1)
        reds = self.reds_of(base, layer)
        for n in names.split("+"):
            r = self.branches[n] if n in self.branches else self.merged[n]
            reds |= r["reds"]
            if layer == "gate":
                reds |= r["gate_reds"]
            reds -= r.get("fixes", set())                  # 這張卡修好的 main 紅項
        return reds


class FakeExecutor:
    """start 立刻決定結果，poll 第一次就回（可設 delay 輪數）。"""
    def __init__(self, repo, delay=0, flaky=None, flaky_p=0.0, rng=None):
        self.repo, self.delay = repo, delay
        self.flaky, self.flaky_p, self.rng = flaky, flaky_p, rng
        self.started, self.cancelled = [], []
        self.live_cores = []
        self.once = {}   # 層 → 第一次完整跑會紅一次的項目（之後不再紅）
        self.force = {}  # commit → 強制狀態（"infra"/"timeout"）
        self.can_start_refuse = None   # 設了就回這個拒絕原因（dict 或字串），模擬檢出前問到開不起來

    def can_start(self, cores, path):
        return self.can_start_refuse

    def start(self, job):
        # 核絕不共用
        for c in job.cores:
            assert c not in self.live_cores, f"核 {c} 被兩個工作共用"
        self.live_cores.extend(job.cores)
        h = type("H", (), {})()
        h.job, h.left, h.pgid = job, self.delay, 1000 + len(self.started)
        self.started.append(job)
        return h

    def poll(self, h):
        if h.left > 0:
            h.left -= 1
            return None
        for c in h.job.cores:
            self.live_cores.remove(c)
        sha = h.job.workdir
        st = self.force.get(sha)
        if st:
            return JobResult(st, None)
        reds = self.repo.reds_of(sha, "gate" if h.job.layer != "selftest" else "selftest")
        if getattr(h.job, "only", None):
            reds = set(reds) & set(h.job.only.split(","))            # 單獨重跑只看指定項目
        elif self.once.get(h.job.layer) and sha != self.repo.main:
            reds = set(reds) | self.once[h.job.layer]                # 只紅一次的項目（計時類抖動）
            self.once[h.job.layer] = set()
        if self.flaky and self.rng and self.rng.random() < self.flaky_p:
            reds = set(reds) | {self.flaky}                                # 抖動項：跟程式碼無關，隨機紅
        if reds and getattr(h.job, "log_path", None):                       # 紅的時候留一份像樣的記錄，讓排隊器抽失敗原因
            try:
                os.makedirs(os.path.dirname(h.job.log_path), exist_ok=True)
                with open(h.job.log_path, "w", encoding="utf-8") as f:
                    f.write("開始\n" + "".join("FAIL %s: 斷言失敗 %s\n  at x.py:1\n" % (r, r) for r in sorted(reds)))
            except OSError:
                pass
        return JobResult("fail" if reds else "pass", 1 if reds else 0, sorted(reds))

    def cancel(self, h):
        self.cancelled.append(h)
        for c in h.job.cores:
            if c in self.live_cores:
                self.live_cores.remove(c)


# ---- 在看板單裡跑 jet 自測（TOOL-JET-SELFTEST-IN-JOB）----
# 看板單裡，pytest 和它的祖先（單的 bash -c）都被綁在租到的幾顆核上，是 PID 1 親和的真子集；
# 它們不在測試 Executor 的 own_pgids 裡，照預設基準會被當成「綁核的外人」。
# 測試一律拿「測試行程自己的親和」當基準：跟我一樣被綁在這幾顆的不算外人。
SELF_BASE = frozenset(os.sched_getaffinity(0))


def free_cores(n_min: int = 4):
    """本行程可用的核裡，沒被別人綁住的；不到 n_min 顆就退回全部。"""
    from jet import cores
    allowed = sorted(SELF_BASE)
    try:
        busy = cores.foreign_busy(allowed, set(), baseline=set(SELF_BASE))
    except Exception:
        busy = set()
    free = [c for c in allowed if c not in busy]
    return free if len(free) >= n_min else allowed


def make_executor(*a, **kw):
    """測試用的真 Executor：沒指定基準時用測試行程自己的親和。"""
    from jet.executor import Executor
    kw.setdefault("baseline_cpus", set(SELF_BASE))
    return Executor(*a, **kw)
