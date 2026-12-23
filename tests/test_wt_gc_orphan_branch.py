"""TOOL-JET-WT-GC-ORPHAN-BRANCH：孤兒判斷也看分支／detached HEAD 對不對得到開著的卡；wt_gc.mode 開關。

v104 把名字對不上卡號、其實屬於開著的卡的工作樹當孤兒刪了（tmp/wt_oc_pauseclip 等 4 棵）。
"""
import unittest

from jet import config
from jet.wt_gc import WtGc
from tests.test_wt_gc import WtGcTest as _Base, _capture_logs, _git, _set_mtime


class WtGcOrphanBranchTest(unittest.TestCase):
    setUp = _Base.setUp                   # 只借暫存 repo 與工具函式，不繼承 test_wt_gc 的案例（免得重跑一遍）
    _dac_worktree = _Base._dac_worktree
    _commit_in = _Base._commit_in

    def _wob(self, case, ok, detail=""):
        print(f"WOB_TEST case={case} ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, detail)

    def _gc(self, cards, **kw):
        return WtGc([self.repo], cards_provider=lambda: cards,
                    procs_provider=lambda: [], protected_paths_provider=lambda: [], **kw)

    def test_branch_matches_open_card(self):
        ok, detail = False, ""
        try:
            wt = self._dac_worktree("tmp/wt_oc_pauseclip", branch="dev/fix-netcrowd-pause-clip")
            _git(wt, "push", "-q", "origin", "dev/fix-netcrowd-pause-clip")
            _set_mtime(wt, self.now - 3 * 3600)
            cards = [{"id": "FIX-NETCROWD-PAUSE-CLIP", "branch": "dev/fix-netcrowd-pause-clip", "stage": "developing"}]
            with _capture_logs() as msgs:
                summ = self._gc(cards).run_once(now=self.now)
                self._gc(cards).run_once(now=self.now)
            ok = (__import__("os").path.isdir(wt) and not summ["deleted"]
                  and sum("JET_WT_GC_SKIP why=open_card_branch card=FIX-NETCROWD-PAUSE-CLIP path=tmp/wt_oc_pauseclip" in m
                          for m in msgs) >= 1)
            detail = f"summ={summ} msgs={msgs}"
        finally:
            self._wob("branch_matches_open_card", ok, detail)

    def test_detached_head_matches(self):
        ok, detail = False, ""
        try:
            import os
            # 審查用 detached 樹：HEAD 等於卡的 submitted_commit
            a = self._dac_worktree("tmp/wt_s1_dup_vs_host_review1")
            sha_a = _git(a, "rev-parse", "HEAD").strip()
            _set_mtime(a, self.now - 3 * 3600)
            # 另一棵 detached：HEAD 等於卡分支的頭（遠端參照）
            b0 = self._dac_worktree("tmp/wt_tmp_mk", branch="dev/dup-vs-host")
            sha_b = self._commit_in(b0, "b.txt", "b\n", "b")
            _git(b0, "push", "-q", "origin", "dev/dup-vs-host")
            _git(self.repo, "fetch", "-q", "origin")
            b = self._dac_worktree("tmp/wt_oc_dupvshost")
            _git(b, "checkout", "-q", "--detach", sha_b)
            _set_mtime(b, self.now - 3 * 3600)
            cards = [{"id": "R-OTHER", "branch": "dev/r-other", "stage": "developing", "submitted_commit": sha_a},
                     {"id": "NET-DUP-VS-HOST", "branch": "dev/dup-vs-host", "stage": "reviewing"}]
            summ = self._gc(cards).run_once(now=self.now)
            ok = os.path.isdir(a) and os.path.isdir(b) and not summ["deleted"]
            detail = f"summ={summ}"
        finally:
            self._wob("detached_head_matches", ok, detail)

    def test_mode_off_dry(self):
        ok, detail = False, ""
        try:
            import os
            wt = self._dac_worktree("tmp/wt_oc_true_orphan_mode")
            _set_mtime(wt, self.now - 3 * 3600)
            cards = [{"id": "X-1", "branch": "dev/x-1", "stage": "developing"}]
            off = self._gc(cards, mode_provider=lambda: "off").tick(now=self.now, force=True)
            alive_off = os.path.isdir(wt)
            with _capture_logs() as msgs:
                dry = self._gc(cards, mode_provider=lambda: "dry").tick(now=self.now, force=True)
            alive_dry = os.path.isdir(wt)
            printed = any("JET_WT_GC why=orphan" in m and "dry=1" in m and "tmp/wt_oc_true_orphan_mode" in m for m in msgs)
            # 設定解析：三個值收、其他值擋、預設 on
            import tempfile, json
            good = all(config._wt_gc_mode(v) == v for v in ("off", "dry", "on")) and config._wt_gc_mode(None) == "on"
            try:
                config._wt_gc_mode("maybe")
                bad_rejected = False
            except config.ConfigError:
                bad_rejected = True
            ok = (alive_off and off.get("mode") == "off" and not off["deleted"]
                  and alive_dry and dry.get("mode") == "dry" and "tmp/wt_oc_true_orphan_mode" in dry["dry"] and printed
                  and good and bad_rejected)
            detail = f"off={off} dry={dry} msgs={msgs}"
        finally:
            self._wob("mode_off_dry", ok, detail)

    def test_true_orphan_deleted(self):
        ok, detail = False, ""
        try:
            import os
            wt = self._dac_worktree("tmp/wt_oc_really_orphan")
            _set_mtime(wt, self.now - 3 * 3600)
            cards = [{"id": "X-2", "branch": "dev/x-2", "stage": "developing", "submitted_commit": "f" * 40}]
            summ = self._gc(cards, mode_provider=lambda: "on").tick(now=self.now, force=True)
            ok = not os.path.exists(wt) and "tmp/wt_oc_really_orphan" in summ["deleted"]
            detail = f"summ={summ}"
        finally:
            self._wob("true_orphan_deleted", ok, detail)


del _Base
