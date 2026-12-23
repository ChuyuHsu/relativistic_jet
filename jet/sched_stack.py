"""疊單背景算（TOOL-JET-REGEN-OFFLOOP）：stack()（含重產）交給一條背景執行緒，主迴圈只問「好了沒」。

規矩：
  · 一次只算一份，照交單先後；每個步驟（直合、派自測、批測…）同時最多一份沒算完的單。
  · 結果用「全部輸入」當鍵：底、每張卡的頭、舊尖端名單、重產設定。輸入變了鍵就對不上，舊結果丟掉、用新輸入重算；
    算到一半的那份讓它算完（不殺重產指令）。
  · 兩個例外：派自測時 main 前進不作廢（合入前直合／批測會用最新的底再疊一次），見 _stack_selftest；
    直合時目標只多了純文件，就把算好的提交接到新頭上、不重產，見 _stack_direct。
  · 背景只建物件與 worktree，不動任何 ref；資料庫也只有主執行緒碰。
"""
import copy
import threading
import time
from collections import OrderedDict
from typing import Dict, List, Optional, Tuple

from .gitops import StackResult
from .sched_common import log

STEP_SLOW_S = 5.0           # 主迴圈一步超過幾秒就印 JET_STEP_SLOW
RESULTS_MAX = 64            # 算好的結果留幾份（組批會對同一批縮小重疊好幾次，前幾次的結果還要用）


class _Req:
    def __init__(self, step: str, key: tuple, repo, base: str, items: List[Tuple[str, str]]):
        self.step, self.key, self.repo, self.base, self.items = step, key, repo, base, items
        self.res = None
        self.err: Optional[BaseException] = None
        self.used = False
        self.spent = False                                 # 已拿去開測或退回：之後重測要用新的底，不准再跨底沿用
        self.reuse_logged: Optional[str] = None


class StackWorker:
    def __init__(self):
        self._cv = threading.Condition()
        self._queue: List[_Req] = []
        self._running: Optional[_Req] = None
        self._done: "OrderedDict[tuple, _Req]" = OrderedDict()
        self._thread: Optional[threading.Thread] = None

    def pending(self, step: str) -> bool:
        """這個步驟有沒有還沒算完的單。"""
        with self._cv:
            return any(r.step == step for r in self._queue + ([self._running] if self._running else []))

    def running(self) -> bool:
        with self._cv:
            return self._running is not None

    def finish_current(self) -> None:
        """交接／停機前：還沒開始的不做了，正在算的等它算完（重產指令有自己的逾時，不會無限等）。"""
        with self._cv:
            self._queue.clear()
            while self._running is not None:
                self._cv.wait()

    def ask(self, step: str, key: tuple, repo, base: str, items):
        """算好了回結果（背景丟的例外在這裡原樣丟出來）；還沒好回 None，沒交過單就交一份。"""
        key = (step,) + key
        with self._cv:
            r = self._done.get(key)
            if r is not None:
                r.used = True
                self._done.move_to_end(key)
                if r.err is not None:
                    del self._done[key]                    # 出錯的不留：下一輪重算
                    raise r.err
                return r.res
            for k in [k for k, d in self._done.items() if d.step == step and not d.used]:
                del self._done[k]
                log.info("JET_STACK_STALE step=%s n=%d base=%s", step, len(k[2]), k[1][:9])
            if not any(q.step == step for q in self._queue + ([self._running] if self._running else [])):
                self._queue.append(_Req(step, key, repo, base, items))
                if self._thread is None:
                    self._thread = threading.Thread(target=self._run, name="jet-stack", daemon=True)
                    self._thread.start()
            return None

    def reusable(self, step: str, key: tuple) -> List[_Req]:
        """底或舊尖端名單不同，但每張卡的名字與頭、重產設定都一樣、還沒用掉的結果（新的在前）。
        鍵完全一樣的已經有了就回空的：照 ask 的路走。"""
        with self._cv:
            if (step,) + key in self._done:
                return []
            return [r for r in reversed(list(self._done.values()))
                    if r.step == step and r.err is None and not r.spent and r.key[2] == key[1] and r.key[5] == key[4]]

    def spend(self, step: str, items) -> None:
        with self._cv:
            for r in self._done.values():
                if r.step == step and r.key[2] == tuple(items):
                    r.spent = True

    def _run(self) -> None:
        while True:
            with self._cv:
                if not self._queue:
                    self._thread = None                    # 沒事就收掉，下次交單再起
                    return
                r = self._running = self._queue.pop(0)
            t0 = time.monotonic()
            try:
                r.res = r.repo.stack(r.base, r.items)
            except BaseException as e:                     # 帶回主執行緒丟，跟同步算時一樣處理
                r.err = e
            log.info("JET_STACK_DONE n=%d s=%.1f regen=%d skip=%d%s", len(r.items), time.monotonic() - t0,
                     r.repo.regen_runs, r.repo.regen_skips, f" err={type(r.err).__name__}" if r.err else "")
            with self._cv:
                self._done[r.key] = r
                while len(self._done) > RESULTS_MAX:
                    self._done.popitem(last=False)
                self._running = None
                self._cv.notify_all()


class StackMixin:
    def _stack_key(self, base: str, items):
        """（鍵, 這幾張卡的舊尖端）。鍵的欄位順序 StackWorker.reusable 有用到。"""
        rc = self.repo.regen
        old: Dict[str, frozenset] = {n: self.repo.old_tips[n] for n, _ in items if n in self.repo.old_tips}
        return (base, tuple(items), self.repo.squashed_tips, tuple(sorted(old.items(), key=lambda kv: kv[0])),
                (tuple(rc.cmd), tuple(rc.paths), rc.timeout_s, rc.message)), old

    def _stack(self, step: str, base: str, items):
        """疊單。沒設 compose.regen（或假 repo）就直接算；有設就交背景，還沒好回 None——呼叫端這一輪跳過這一步。"""
        if getattr(self.repo, "regen", None) is None:
            return self.repo.stack(base, items)
        key, old = self._stack_key(base, items)
        view = copy.copy(self.repo)                        # 主迴圈每輪會換掉舊尖端名單：背景看交單當下的那份（鏡像、鎖、快取共用）
        view.old_tips, view.regen_runs, view.regen_skips = old, 0, 0
        return self._stacker.ask(step, key, view, base, list(items))

    def _stack_selftest(self, base: str, items):
        """派自測用的疊單：回（結果, 算的時候的底）；還沒好回（None, base）。
        算好的底是現在這個底的祖先就照用，不然 main 換得比疊單快時永遠派不出去。合入那幾步不准走這裡。"""
        if getattr(self.repo, "regen", None) is not None:
            for r in self._stacker.reusable("selftest", self._stack_key(base, items)[0]):
                if not self.repo.is_ancestor(r.base, base):
                    continue
                r.used = True
                if r.reuse_logged != base:                 # 等核時每輪都會來問：同一個底只印一次
                    r.reuse_logged = base
                    log.info("JET_STACK_REUSE card=%s base=%s now=%s", items[-1][0], r.base[:9], base[:9])
                return r.res, r.base
        return self._stack("selftest", base, items), base

    def _stack_direct(self, base: str, items):
        """直合用的疊單（單張卡）：算好之後目標換頭、但只多了純文件，就接到新頭上，不然一直有人推文件就永遠合不進去。
        其他換頭照舊重算。推的當下又換頭時，原本那份還在，下一輪再接一次。"""
        if getattr(self.repo, "regen", None) is not None:
            for r in self._stacker.reusable("direct", self._stack_key(base, items)[0]):
                if r.res.kept != [0] or r.res.failed or r.res.empty:
                    continue
                tip = self.repo.carry_docs(r.base, r.res.prefixes[0], base)
                if tip is None:
                    continue
                r.used = True                              # 有拿去用：別張卡交單時不要當過期清掉
                log.info("JET_STACK_CARRY step=direct card=%s base=%s now=%s", items[0][0], r.base[:9], base[:9])
                return StackResult([0], [tip], regen={0: tip} if r.res.regen else {})
        return self._stack("direct", base, items)

    def _stack_spent(self, items) -> None:
        """這份疊單已經拿去開測或退回了：同一個頭之後再測（重測、重試）要疊在當時最新的底上。"""
        self._stacker.spend("selftest", items)

    def _step(self, name: str, fn, *args):
        """跑主迴圈的一步，超過 STEP_SLOW_S 秒印一行。"""
        t0 = time.monotonic()
        try:
            return fn(*args)
        finally:
            s = time.monotonic() - t0
            if s > STEP_SLOW_S:
                log.warning("JET_STEP_SLOW step=%s s=%.1f", name, s)
