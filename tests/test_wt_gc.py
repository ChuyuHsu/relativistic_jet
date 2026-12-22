"""工作樹自動清理（TOOL-JET-WT-GC）：①卡變 merged 它的樹被刪；②卡被退樹留著；
③樹有租約（在用）不刪、放掉後下輪再刪；④碟超過水位從最舊的刪到 <70%、保護清單不碰；
⑤--dry-run 只列出不刪。全用暫存假 repo 與注入的假卡資料，不碰真 repo、不讀真看板。
"""
import logging
import os
import subprocess
import tempfile
import time
import unittest
from contextlib import contextmanager

from jet import cli
from jet.wt_gc import WtGc, run_wt_gc_once, slug

BRANCH = "dev/tool-jet-wt-gc"
CARD = "TOOL-JET-WT-GC"


def _git(repo, *args):
    r = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)
    if r.returncode != 0:
        raise AssertionError(f"git {' '.join(args)} 失敗：{r.stderr.strip()[-300:]}")
    return r.stdout


def _set_mtime(path, ts):
    for root, dirs, files in os.walk(path):
        for n in files + dirs:
            try:
                os.utime(os.path.join(root, n), (ts, ts), follow_symlinks=False)
            except OSError:
                pass
    os.utime(path, (ts, ts), follow_symlinks=False)


@contextmanager
def _capture_logs():
    msgs = []

    class Capture(logging.Handler):
        def emit(self, record):
            msgs.append(record.getMessage())

    logger = logging.getLogger("jet.wt_gc")
    handler = Capture(logging.INFO)
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        yield msgs
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)


class WtGcTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="jet-wtgc-")
        self.addCleanup(self._tmp.cleanup)
        self.repo = os.path.join(self._tmp.name, "repo")
        os.makedirs(self.repo)
        _git(self.repo, "init", "-q", "-b", "main", ".")
        _git(self.repo, "config", "user.email", "test@example.com")
        _git(self.repo, "config", "user.name", "test")
        with open(os.path.join(self.repo, "f.txt"), "w", encoding="utf-8") as f:
            f.write("x\n")
        _git(self.repo, "add", ".")
        _git(self.repo, "commit", "-q", "-m", "init")
        self.now = time.time()

    def _plain_tree(self, rel, age_h=0.0):
        p = os.path.join(self.repo, rel)
        os.makedirs(p, exist_ok=True)
        with open(os.path.join(p, "data.txt"), "w", encoding="utf-8") as f:
            f.write("data\n")
        if age_h:
            _set_mtime(p, self.now - age_h * 3600)
        return p

    def _cw_tree(self, branch=BRANCH):
        p = os.path.join(self.repo, "tmp", "cw", "wt", slug(branch))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        _git(self.repo, "worktree", "add", "-q", "-b", branch, p, "HEAD")
        return p

    def _report(self, case, ok, detail=""):
        print(f"WTGC_TEST case={case} ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, detail)

    def test_wt_gc_case1_merged_removes_trees(self):
        cw = self._cw_tree()
        plain = self._plain_tree(os.path.join("tmp", "wt_dev_tool-jet-wt-gc"))
        cards = [{"id": CARD, "branch": BRANCH, "stage": "merged", "status": "claimed"}]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now)
            ok = (not os.path.exists(cw) and not os.path.exists(plain)
                  and "tmp/cw/wt/dev_tool-jet-wt-gc" in summ["deleted"]
                  and any("JET_WT_GC why=card_done" in m and f"card={CARD}" in m and "gb=" in m for m in msgs))
            detail = f"cw={os.path.exists(cw)} plain={os.path.exists(plain)} summ={summ} msgs={msgs}"
        except Exception:
            print("WTGC_TEST case=1 ok=0", flush=True)
            raise
        self._report(1, ok, detail)

    def test_wt_gc_case2_rejected_keeps_tree(self):
        cw = self._cw_tree()
        # 樹放成 3 小時沒動：證明留樹不是因為太新，而是卡被退還開著（對得到開著的卡就不算孤兒）
        _set_mtime(cw, self.now - 3 * 3600)
        cards = [{"id": CARD, "branch": BRANCH, "stage": "rejected", "status": "claimed", "phase": "rejected"}]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now)
            ok = os.path.exists(cw) and not summ["deleted"] and not summ["dry"]
            detail = f"exists={os.path.exists(cw)} summ={summ} msgs={msgs}"
        except Exception:
            print("WTGC_TEST case=2 ok=0", flush=True)
            raise
        self._report(2, ok, detail)

    def test_wt_gc_case3_in_use_not_removed_then_retried(self):
        cw = self._cw_tree()
        cards = [{"id": CARD, "branch": BRANCH, "stage": "merged", "status": "merged"}]
        held = [cw]      # 租約（／排隊工作）的工作目錄就指這棵樹
        gc = WtGc([self.repo], cards_provider=lambda: cards, procs_provider=lambda: [],
                  protected_paths_provider=lambda: list(held))
        try:
            with _capture_logs() as msgs1:
                summ1 = gc.run_once(now=self.now)
            kept = os.path.exists(cw) and not summ1["deleted"]
            held.clear()                       # 租約放掉：這張卡不能被記成處理過，下輪要重試成功
            with _capture_logs() as msgs2:
                summ2 = gc.run_once(now=self.now + 61)
            ok = kept and not os.path.exists(cw) and summ2["deleted"]
            detail = f"kept={kept} summ1={summ1} summ2={summ2} msgs1={msgs1} msgs2={msgs2}"
        except Exception:
            print("WTGC_TEST case=3 ok=0", flush=True)
            raise
        self._report(3, ok, detail)

    def test_wt_gc_case4_disk_watermark_and_protected(self):
        # evidence 分支的工作樹（保護清單）放最舊；busy 有活行程指到；old1/old2/mid 都有開著的卡對應
        _git(self.repo, "branch", "evidence", "HEAD")
        ev = os.path.join(self.repo, "tmp", "wt_evidence")
        os.makedirs(os.path.join(self.repo, "tmp"), exist_ok=True)
        _git(self.repo, "worktree", "add", "-q", ev, "evidence")
        with open(os.path.join(ev, "data.txt"), "w", encoding="utf-8") as f:
            f.write("ev\n")
        _set_mtime(ev, self.now - 20 * 3600)
        old1 = self._plain_tree(os.path.join("tmp", "wt_old1"), age_h=10)
        old2 = self._plain_tree(os.path.join("tmp", "wt_old2"), age_h=9)
        mid = self._plain_tree(os.path.join("tmp", "wt_mid"), age_h=1)
        busy = self._plain_tree(os.path.join("tmp", "wt_busy"), age_h=30)
        sizes = {os.path.basename(p): 100 for p in (ev, old1, old2, mid, busy)}   # 每棵假裝 100 MB

        def fake_du(path):
            return sizes.get(os.path.basename(os.path.realpath(path)), 0)

        # 卡都還開著（碟水位刪的正是這種）：名字含卡號小寫才對得到，孤兒段落不會先刪它們
        cards = [{"id": c, "branch": f"dev/{c.lower()}", "stage": "developing", "status": "claimed"}
                 for c in ("OLD1", "OLD2", "MID", "BUSY")]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [busy + "/game"],
                  protected_paths_provider=lambda: [],
                  usage_provider=lambda: (850, 1000),       # 850 > 80%×1000；刪兩棵 100MB → 650 ≤ 70%
                  du=fake_du)
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now)
            ok = (not os.path.exists(old1) and not os.path.exists(old2)
                  and os.path.exists(mid) and os.path.exists(busy) and os.path.exists(ev)
                  and any("JET_WT_GC_SKIP why=protected" in m for m in msgs)
                  and any("JET_WT_GC why=disk" in m and "used=" in m and "quota=" in m for m in msgs))
            detail = (f"old1={os.path.exists(old1)} old2={os.path.exists(old2)} mid={os.path.exists(mid)} "
                      f"busy={os.path.exists(busy)} ev={os.path.exists(ev)} summ={summ} msgs={msgs}")
        except Exception:
            print("WTGC_TEST case=4 ok=0", flush=True)
            raise
        self._report(4, ok, detail)

    def test_wt_gc_case5_dry_run_only_lists(self):
        cw = self._cw_tree()
        cards = [{"id": CARD, "branch": BRANCH, "stage": "dropped", "status": "dropped"}]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now, dry_run=True)
            listed = os.path.exists(cw) and not summ["deleted"] and summ["dry"]
            dry_lines = any("JET_WT_GC why=card_done" in m and "dry=1" in m for m in msgs)
            # CLI 那條路（run_wt_gc_once + 子命令 --once/--dry-run 旗標）也要能只列不刪
            summ2 = run_wt_gc_once(repo_roots=[self.repo], cards_provider=lambda: cards,
                                   procs_provider=lambda: [], protected_paths_provider=lambda: [],
                                   dry_run=True)
            parser_ok = cli.build_parser().parse_args(["wt-gc", "--once", "--dry-run"])
            cli_ok = (bool(parser_ok.once) and bool(parser_ok.dry_run)
                      and parser_ok.fn is cli.cmd_wt_gc and not summ2["deleted"] and bool(summ2["dry"])
                      and os.path.exists(cw))
            ok = bool(listed and dry_lines and cli_ok)
            detail = f"listed={listed} dry_lines={dry_lines} cli_ok={cli_ok} summ={summ} summ2={summ2} msgs={msgs}"
        except Exception:
            print("WTGC_TEST case=5 ok=0", flush=True)
            raise
        self._report(5, ok, detail)


if __name__ == "__main__":
    unittest.main()
