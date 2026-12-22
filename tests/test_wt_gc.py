"""工作樹自動清理（TOOL-JET-WT-GC）：①卡變 merged 它的樹被刪；②卡被退樹留著；
③樹有租約（在用）不刪、放掉後下輪再刪；④碟超過水位從最舊的刪到 <70%、保護清單不碰；
⑤--dry-run 只列出不刪；⑥卡號比對改邊界 token（R3-2 不撞 R3-2c／R3-20／R3-2-extra，自身與 cw slug 精確路徑照刪）；
⑦名字只對到已結束卡、又對到開卡時不刪；⑧.claude/worktrees/ 前綴保護（遙控會話樹不刪、一般孤兒照刪）；
⑨wt_gc.board_token_file 先讀（jobs 保留原樣、401 只印鍵名不印權杖）。全用暫存假 repo 與注入的假卡資料，不碰真 repo、不讀真看板。
"""
import logging
import os
import subprocess
import tempfile
import time
import unittest
from contextlib import contextmanager

from jet import cli
from jet.wt_gc import BoardCardsFetcher, WtGc, _board_token_files, _name_matches_card, run_wt_gc_once, slug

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

    def test_wt_gc_case6_card_token_boundary(self):
        # 二審回歸：名字比對不可用裸子字串。R3-2 不撞 R3-2c／R3-20／R3-2-extra（含 _ 寫法），自身與 cw slug 精確路徑照刪。
        unit_ok = (
            _name_matches_card("wt_dev_r3-2", "R3-2")
            and _name_matches_card("wt_r3-2", "R3-2")
            and _name_matches_card("wt_r3_2", "R3-2")
            and _name_matches_card("wt_r3-2c", "R3-2c")
            and not _name_matches_card("wt_dev_r3-2c", "R3-2")
            and not _name_matches_card("wt_r3-20", "R3-2")
            and not _name_matches_card("wt_r3-2-extra", "R3-2")
            and not _name_matches_card("wt_r3_2_extra", "R3-2")
            and _name_matches_card("wt_dev_r3-2-extra", "R3-2-EXTRA")
            and not _name_matches_card("wt_dev_tool-jet-main-audit-time", "TOOL-JET-MAIN-AUDIT")
            and _name_matches_card("wt_dev_tool-jet-main-audit", "TOOL-JET-MAIN-AUDIT")
            and not _name_matches_card("wt_pr-net-smoke-counters", "smoke")
            and _name_matches_card("wt_pr-net-smoke-counters", "PR-NET-SMOKE-COUNTERS")
            and not _name_matches_card("wt_fh-bot-01", "BOT-01")
            and not _name_matches_card("wt_netev-01", "EV-01")
        )
        own_dash = self._plain_tree(os.path.join("tmp", "wt_dev_r3-2"))
        own_under = self._plain_tree(os.path.join("tmp", "wt_r3_2"))
        own_cw = self._plain_tree(os.path.join("tmp", "cw", "wt", "dev_r3-2"))
        long_c = self._plain_tree(os.path.join("tmp", "wt_dev_r3-2c"))
        long_20 = self._plain_tree(os.path.join("tmp", "wt_r3-20"))
        long_extra = self._plain_tree(os.path.join("tmp", "wt_r3-2-extra"))
        long_under_extra = self._plain_tree(os.path.join("tmp", "wt_r3_2_extra"))
        long_cw = self._plain_tree(os.path.join("tmp", "cw", "wt", "dev_r3-2c"))
        cards = [{"id": "R3-2", "branch": "dev/r3-2", "stage": "merged", "status": "merged"},
                 {"id": "R3-2c", "branch": "dev/r3-2c", "stage": "reviewing", "status": "claimed"},
                 {"id": "R3-20", "branch": "dev/r3-20", "stage": "developing", "status": "claimed"},
                 {"id": "R3-2-EXTRA", "branch": "dev/r3-2-extra", "stage": "developing", "status": "claimed"}]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now)
            ok = (unit_ok
                  and not os.path.exists(own_dash) and not os.path.exists(own_under)
                  and not os.path.exists(own_cw)
                  and os.path.exists(long_c) and os.path.exists(long_20)
                  and os.path.exists(long_extra) and os.path.exists(long_under_extra)
                  and os.path.exists(long_cw))
            detail = (f"unit_ok={unit_ok} own_dash={os.path.exists(own_dash)} own_under={os.path.exists(own_under)} "
                      f"own_cw={os.path.exists(own_cw)} long_c={os.path.exists(long_c)} long_20={os.path.exists(long_20)} "
                      f"long_extra={os.path.exists(long_extra)} long_under_extra={os.path.exists(long_under_extra)} "
                      f"long_cw={os.path.exists(long_cw)} summ={summ} msgs={msgs}")
        except Exception:
            print("WTGC_TEST case=6 ok=0", flush=True)
            raise
        self._report(6, ok, detail)

    def test_wt_gc_case7_name_match_open_card_keeps_tree(self):
        # 名字路徑歧義時不刪：wt_fh_bot_01 的 bot_01 尾段只靠名字同時對到已結束 BOT-01 與開著 FH-BOT-01。
        own = self._plain_tree(os.path.join("tmp", "wt_bot_01"))
        ambiguous = self._plain_tree(os.path.join("tmp", "wt_fh_bot_01"))
        cards = [{"id": "BOT-01", "branch": "dev/bot-01", "stage": "merged", "status": "merged"},
                 {"id": "FH-BOT-01", "branch": "dev/fh-bot-01", "stage": "developing", "status": "claimed"}]
        gc = WtGc([self.repo], cards_provider=lambda: cards,
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now)
            ok = (not os.path.exists(own) and os.path.exists(ambiguous)
                  and any("JET_WT_GC_SKIP why=open_card_match" in m and "card=BOT-01" in m
                          and "open_card=FH-BOT-01" in m for m in msgs))
            detail = f"own={os.path.exists(own)} ambiguous={os.path.exists(ambiguous)} summ={summ} msgs={msgs}"
        except Exception:
            print("WTGC_TEST case=7 ok=0", flush=True)
            raise
        self._report(7, ok, detail)

    def test_wt_gc_case8_bridge_protected_orphan_still_deleted(self):
        # TOOL-JET-WT-GC-PROTECT-BRIDGE：.claude/worktrees/bridge-x 是已登記的 git worktree 且
        # 3 小時沒動，無卡可對，本該算孤兒；但它在相對 repo 根的前綴保護清單裡，dry-run 不列刪、
        # 印 JET_WT_GC_SKIP why=protected（同一棵連續兩輪只印第一次）；tmp/wt_x 同樣孤兒照列刪。
        bridge = os.path.join(self.repo, ".claude", "worktrees", "bridge-x")
        os.makedirs(os.path.dirname(bridge), exist_ok=True)
        _git(self.repo, "worktree", "add", "-q", "-b", "bridge-x", bridge, "HEAD")
        with open(os.path.join(bridge, "data.txt"), "w", encoding="utf-8") as f:
            f.write("data\n")
        _set_mtime(bridge, self.now - 3 * 3600)
        orphan = self._plain_tree(os.path.join("tmp", "wt_x"), age_h=3)
        gc = WtGc([self.repo], cards_provider=lambda: [],
                  procs_provider=lambda: [], protected_paths_provider=lambda: [])
        try:
            with _capture_logs() as msgs:
                summ = gc.run_once(now=self.now, dry_run=True)
            with _capture_logs() as msgs2:
                summ2 = gc.run_once(now=self.now, dry_run=True)
        except Exception:
            print("WPB_TEST case=bridge_protected ok=0", flush=True)
            print("WPB_TEST case=orphan_still_deleted ok=0", flush=True)
            raise
        bridge_rel = os.path.join(".claude", "worktrees", "bridge-x")
        orphan_rel = os.path.join("tmp", "wt_x")
        skip_lines = [m for m in (msgs + msgs2)
                      if "JET_WT_GC_SKIP why=protected" in m and f"path={bridge_rel}" in m]
        bridge_ok = (
            os.path.exists(bridge)
            and bridge_rel in summ.get("skipped_protected", [])
            and bridge_rel in summ2.get("skipped_protected", [])
            and bridge_rel not in summ.get("dry", [])
            and bridge_rel not in summ.get("deleted", [])
            and len(skip_lines) == 1
        )
        orphan_ok = (
            os.path.exists(orphan)
            and orphan_rel in summ.get("dry", [])
            and orphan_rel in summ2.get("dry", [])
            and orphan_rel not in summ.get("deleted", [])
            and any("JET_WT_GC why=orphan" in m and f"path={orphan_rel}" in m and "dry=1" in m
                    for m in msgs)
        )
        detail = (f"bridge_exists={os.path.exists(bridge)} orphan_exists={os.path.exists(orphan)} "
                  f"summ={summ} summ2={summ2} msgs={msgs} msgs2={msgs2}")
        print(f"WPB_TEST case=bridge_protected ok={1 if bridge_ok else 0}", flush=True)
        print(f"WPB_TEST case=orphan_still_deleted ok={1 if orphan_ok else 0}", flush=True)
        self.assertTrue(bridge_ok, detail)
        self.assertTrue(orphan_ok, detail)

    def test_wt_gc_case9_board_token_key_first(self):
        # TOOL-JET-WT-GC-PROTECT-BRIDGE 補：wt_gc.board_token_file 先讀，原 jobs／source／notify
        # 排後面、同檔去重；config.parse 真的載得到該鍵且 jobs.token_file 原樣；401 全滅只印
        # JET_WT_GC_BOARD_FAIL why=unauthorized token=wt_gc.board_token_file（鍵名，不印權杖內容），
        # 連呼兩次只印第一次（既有 _fail 去重）。看板呼叫用假 urlopen 回 401，不碰真看板。
        import urllib.error
        from types import SimpleNamespace
        from unittest import mock

        from jet import config as jet_config

        def _tok(name, secret):
            p = os.path.join(self._tmp.name, name)
            with open(p, "w", encoding="utf-8") as f:
                f.write(secret + "\n")
            return p

        wt_tok = _tok("wt_token.txt", "secret-wt-token")
        jobs_tok = _tok("jobs_token.txt", "secret-jobs-token")
        src_tok = _tok("src_token.txt", "secret-src-token")
        notify_tok = _tok("notify_token.txt", "secret-notify-token")
        cfg = SimpleNamespace(
            jobs_url="https://board.example", wt_gc_board_token_file=wt_tok,
            jobs_token_file=jobs_tok, source={"url": "https://board.example", "token_file": src_tok},
            notify_destinations=[{"token_file": notify_tok}])
        order_ok = _board_token_files(cfg) == [wt_tok, jobs_tok, src_tok, notify_tok]
        dedup_cfg = SimpleNamespace(
            jobs_url="https://board.example", wt_gc_board_token_file=jobs_tok,
            jobs_token_file=jobs_tok, source=None, notify_destinations=[])
        dedup_ok = _board_token_files(dedup_cfg) == [jobs_tok]
        parsed = jet_config.parse(
            {"git": {"remote": "x"}, "cores": {"pool": "2-9"}, "commands": {"test": ["t"]},
             "jobs": {"token_file": jobs_tok}, "wt_gc": {"board_token_file": wt_tok}})
        parse_ok = (parsed.wt_gc_board_token_file == wt_tok
                    and parsed.jobs_token_file == jobs_tok
                    and _board_token_files(parsed) == [wt_tok, jobs_tok])

        def _raise401(*args, **kwargs):
            raise urllib.error.HTTPError("https://board.example/api/cards", 401,
                                          "unauthorized", hdrs=None, fp=None)

        fetcher = BoardCardsFetcher(cfg)
        try:
            with mock.patch("urllib.request.urlopen", side_effect=_raise401):
                with _capture_logs() as msgs:
                    result = fetcher()
                with _capture_logs() as msgs2:
                    result2 = fetcher()
        except Exception:
            print("WPB_TEST case=board_token_key_first ok=0", flush=True)
            raise
        fail_lines = [m for m in (msgs + msgs2) if "JET_WT_GC_BOARD_FAIL why=unauthorized" in m]
        unauthorized_ok = (
            result is None and result2 is None
            and len(fail_lines) == 1
            and "token=wt_gc.board_token_file" in fail_lines[0]
            and not any("secret-" in m for m in (msgs + msgs2))
        )
        ok = bool(order_ok and dedup_ok and parse_ok and unauthorized_ok)
        detail = (f"order_ok={order_ok} dedup_ok={dedup_ok} parse_ok={parse_ok} "
                  f"unauthorized_ok={unauthorized_ok} order={_board_token_files(cfg)} "
                  f"fail_lines={fail_lines} msgs={msgs} msgs2={msgs2}")
        print(f"WPB_TEST case=board_token_key_first ok={1 if ok else 0}", flush=True)
        self.assertTrue(ok, detail)


if __name__ == "__main__":
    unittest.main()
