"""磁碟額度與自動清理（jet/diskquota.py）。"""
import os
import shutil
import subprocess
import tempfile
import time
import unittest
from types import SimpleNamespace

from jet.diskquota import DiskGuard, _in_use_by_procs


def cfg(**kw):
    d = dict(disk_quota_mb=100, disk_measure_paths=[], disk_idle_globs=[], disk_idle_exclude=[], disk_idle_marker=[], disk_target_ratio=0.9,
             disk_floor_free_mb=0, disk_sweep_s=600, disk_min_age_s=1800, disk_idle_age_s=86400, disk_idle_owner_up=2,
             disk_worktree_globs=[], disk_worktree_exclude=[], disk_worktree_remote="origin",
             disk_worktree_min_age_s=86400, disk_worktree_target_ratio=0.95,
             disk_blocked_after_s=600, main_branch="main")
    d.update(kw)
    return SimpleNamespace(**d)


DEV_IDENT = ("dev", "dev@x", "dev", "dev@x")
JET_IDENT = ("jet", "jet@localhost", "jet", "jet@localhost")   # 與 gitops._IDENT 一致（排隊器建立提交的身分）


class FakeGit:
    """假 git：預設乾淨＋已推上遠端；dirty／unpushed（未推數）／no_remote／detached／cherry／contains／ahead／ident 控制（第二階段五條件與第 1、2 類反例用）。"""

    def __init__(self):
        self.dirty = set()
        self.unpushed = {}      # 路徑 → 未推提交數（字串）
        self.no_remote = set()  # 路徑：沒有遠端對應
        self.detached = set()   # 路徑：detached HEAD
        self.cherry = {}        # 路徑 → (rc, 輸出)
        self.contains = {}      # 路徑 → (rc, 輸出)（branch -r --contains）
        self.heads = {}         # 路徑 → HEAD sha
        self.ahead = {}         # 路徑 → 未推 sha 清單（蓋過 unpushed 數）
        self.ident = {}         # sha → (作者名, 作者信, 提交者名, 提交者信)
        self.delete_on_status = set()   # 路徑：status 被查到時先把目錄刪掉（模擬外部每日腳本先刪）

    def ahead_shas(self, p):
        if p in self.ahead:
            return list(self.ahead[p])
        try:
            n = int(self.unpushed.get(p, "0") or 0)
        except ValueError:
            n = 0
        return ["%040x" % (i + 1) for i in range(n)]

    def __call__(self, argv):
        p, args = argv[2], argv[3:]
        if args[:2] == ["rev-parse", "--is-inside-work-tree"]:
            return (0, "true\n")
        if args[:1] == ["status"]:
            if p in self.delete_on_status:
                shutil.rmtree(p, ignore_errors=True)
            return (0, " M f\n") if p in self.dirty else (0, "")
        if args[:1] == ["symbolic-ref"]:
            return (1, "") if p in self.detached else (0, "dev/x\n")
        if args == ["rev-parse", "HEAD"]:
            return (0, self.heads.get(p, "a" * 40) + "\n")
        if "@{upstream}" in args:
            return (1, "") if p in self.no_remote else (0, "origin/dev/x\n")
        if args[:1] == ["show-ref"]:
            return (1, "")
        if args[:1] == ["rev-list"]:
            if "--count" in args:
                return (0, str(len(self.ahead_shas(p))) + "\n")
            shas = self.ahead_shas(p)
            return (0, "\n".join(shas) + ("\n" if shas else ""))
        if args[:1] == ["cherry"]:
            return self.cherry.get(p, (1, ""))
        if args[:1] == ["branch"]:
            return self.contains.get(p, (0, ""))
        if args[:1] == ["log"] and "--no-walk" in args:
            out = []
            for s in args:
                if len(s) == 40 and all(c in "0123456789abcdef" for c in s):
                    an, ae, cn, ce = self.ident.get(s, DEV_IDENT)
                    out.append(f"{s}|{an}|{ae}|{cn}|{ce}")
            return (0, "\n".join(out) + ("\n" if out else ""))
        if args[:1] == ["worktree"]:
            return (0, "")
        return (1, "")


def mk(path, old_s=0.0):
    os.makedirs(path, exist_ok=True)
    with open(os.path.join(path, "f"), "w") as f:
        f.write("x")
    t = time.time() - old_s
    for root, dirs, files in os.walk(path):
        for n in dirs + files:
            os.utime(os.path.join(root, n), (t, t))
        os.utime(root, (t, t))
    os.utime(path, (t, t))


class T(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.wt = os.path.join(self.tmp, "work", "wt")
        os.makedirs(self.wt)
        self.sizes = {}

    def du(self, p):
        p = os.path.abspath(p)
        return sum(v for k, v in self.sizes.items() if k == p or k.startswith(p + os.sep))

    def guard(self, procs=(), git=None, clock=None, **kw):
        g = DiskGuard(cfg(**kw), self.wt, clock=clock or time.time, procs=lambda: list(procs), du=self.du,
                      free_mb=lambda p: 10 ** 7, git_run=git or FakeGit())
        return g

    def tree(self, name, age_h, size_mb, root=None):
        """建一棵假 worktree（名稱, 幾小時前動過, 假用量 MB），回 (路徑, 根目錄)。"""
        root = root or os.path.join(self.tmp, "trees")
        p = os.path.join(root, name)
        mk(p, age_h * 3600)
        self.sizes[os.path.abspath(p)] = size_mb
        return p, root

    def wt_guard(self, fake=None, procs=(), **kw):
        root = os.path.join(self.tmp, "trees")
        kw.setdefault("disk_measure_paths", [root])
        kw.setdefault("disk_worktree_globs", [os.path.join(root, "wt_*")])
        return self.guard(procs=procs, git=fake or FakeGit(), **kw)

    def test_orphan_wt_removed_but_protected_kept(self):
        a, b, c, d = (os.path.join(self.wt, x) for x in "abcd")
        mk(a, 7200); mk(b, 7200); mk(c, 7200); mk(d, 60)
        g = self.guard(procs=[c + "/game"])
        g.sweep({os.path.realpath(b)})
        self.assertFalse(os.path.exists(a))          # 沒主人：清
        self.assertTrue(os.path.exists(b))           # 資料庫還在用
        self.assertTrue(os.path.exists(c))           # 有行程 cwd 在裡面
        self.assertTrue(os.path.exists(d))           # 剛建
        self.assertEqual(g.total_removed, 1)

    def test_idle_godot_old_first_until_target(self):
        root = os.path.join(self.tmp, "proj", "tmp")
        paths = []
        for i, age in enumerate([3 * 3600, 5 * 3600, 4 * 3600, 2 * 3600]):
            p = os.path.join(root, f"wt_{i}", "game", ".godot")
            mk(p, age)
            self.sizes[os.path.abspath(p)] = 40
            paths.append(p)
        g = self.guard(disk_measure_paths=[root], disk_idle_globs=[os.path.join(root, "wt_*/game/.godot")])
        g.sweep(set())                               # 160 > 90：清最舊的 wt_1、wt_2 → 80
        self.assertEqual([os.path.exists(p) for p in paths], [True, False, False, True])
        self.assertEqual(g.usage_mb, 80)
        self.assertIsNone(g.why_low())

    def test_idle_too_old_removed_even_under_quota(self):
        p = os.path.join(self.tmp, "x", "wt_old", "game", ".godot")
        mk(p, 3 * 86400)
        g = self.guard(disk_idle_globs=[os.path.join(self.tmp, "x", "*/game/.godot")])
        g.sweep(set())
        self.assertFalse(os.path.exists(p))

    def test_idle_owner_in_use_kept(self):
        p = os.path.join(self.tmp, "x", "wt_busy", "game", ".godot")
        mk(p, 3 * 86400)
        owner = os.path.realpath(os.path.join(self.tmp, "x", "wt_busy"))
        g = self.guard(procs=["godot --headless --path " + owner + "/game"], disk_idle_globs=[os.path.join(self.tmp, "x", "*/game/.godot")])
        g.sweep(set())
        self.assertTrue(os.path.exists(p))
        g2 = self.guard(procs=["bash", owner])
        g2.sweep(set())
        self.assertTrue(os.path.exists(p))

    def test_why_low_quota_and_floor(self):
        g = self.guard()
        self.assertIsNone(g.why_low())
        g.usage_mb = 150
        self.assertIn("超過額度", g.why_low())
        g.usage_mb = 50
        g._free = lambda p: 5
        g.cfg.disk_floor_free_mb = 10
        self.assertIn("保底", g.why_low())
        self.assertIsNone(self.guard(disk_quota_mb=0).why_low())

    def test_measure_paths_glob_dedup(self):
        for n in ("wt_a", "wt_b"):
            os.makedirs(os.path.join(self.tmp, "p", n))
        g = self.guard(disk_measure_paths=[os.path.join(self.tmp, "p", "wt_*"), os.path.join(self.tmp, "p"),
                                           os.path.join(self.tmp, "p", "wt_a")])
        self.assertEqual(g.measure_paths(), [os.path.join(self.tmp, "p")])
        g2 = self.guard(disk_measure_paths=[os.path.join(self.tmp, "p", "wt_*")])
        self.assertEqual([os.path.basename(x) for x in g2.measure_paths()], ["wt_a", "wt_b"])

    def test_marker_and_exclude(self):
        base = os.path.join(self.tmp, "m")
        ours, other, keep = (os.path.join(base, n, "game", ".godot") for n in ("ours", "other", "keep"))
        for p in (ours, other, keep):
            mk(p, 3 * 86400)
        for n in ("ours", "keep"):
            open(os.path.join(base, n, "game", "project.godot"), "w").close()
        g = self.guard(disk_idle_globs=[os.path.join(base, "*/game/.godot")], disk_idle_marker=["game/project.godot"],
                       disk_idle_exclude=[os.path.join(base, "keep")])
        g.sweep(set())
        self.assertFalse(os.path.exists(ours))
        self.assertTrue(os.path.exists(other))       # 沒標記：不是本專案
        self.assertTrue(os.path.exists(keep))        # 排除清單

    def test_mentions(self):
        self.assertTrue(_in_use_by_procs("/a/wt_1", ["/a/wt_1"]))
        self.assertTrue(_in_use_by_procs("/a/wt_1", ["x --path=/a/wt_1/game"]))
        self.assertFalse(_in_use_by_procs("/a/wt_1", ["/a/wt_10", "cd /a/wt_12/game"]))

    def test_step_background(self):
        a = os.path.join(self.wt, "a")
        mk(a, 7200)
        g = self.guard()
        g.step([], wait=True)
        self.assertFalse(os.path.exists(a))
        mk(a, 7200)
        g.step([], wait=True)                        # 沒到時間：不跑
        self.assertTrue(os.path.exists(a))


    # ---------- 第二階段：整棵刪閒置 worktree ----------
    def test_worktree_stage2_oldest_first_stops_under_95pct(self):
        old, root = self.tree("wt_old", 50, 40)
        mid, _ = self.tree("wt_mid", 40, 40, root)
        new, _ = self.tree("wt_new", 30, 40, root)
        g = self.wt_guard()                       # 用量 120 > 額度 100；刪最舊 40 → 80 ≤ 95 就停
        g.sweep(set())
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.exists(mid))
        self.assertTrue(os.path.exists(new))
        self.assertEqual(g.last_worktree_removed, [old])
        self.assertEqual(g.undeletable_worktrees, [])
        self.assertLessEqual(g.usage_mb, 95)

    def test_worktree_stage2_sibling_and_root_procs_do_not_block_oldest(self):
        # Claude 退回重現：活行程在別棵 worktree 或在專案根（tmp/wt_* 的兩層上）時，
        # 刪除前再確認不得往上找主人（_protected），最舊那棵照樣刪、刪到 95% 就停。
        old, root = self.tree("wt_old", 50, 40)
        mid, _ = self.tree("wt_mid", 40, 40, root)
        new, _ = self.tree("wt_new", 30, 40, root)
        busy, _ = self.tree("wt_busy", 1, 40, root)       # 另一棵正在用的
        g = self.wt_guard(procs=[busy + "/game", self.tmp])   # 別棵裡一條、專案根（trees 的上一層）一條
        g.sweep(set())                               # 用量 160 > 100；刪 wt_old、wt_mid 各 40 → 80 ≤ 95 停
        self.assertFalse(os.path.exists(old))
        self.assertFalse(os.path.exists(mid))
        self.assertTrue(os.path.exists(new))         # 刪到 95% 就停，沒繼續刪
        self.assertTrue(os.path.exists(busy))        # 真的被活行程指到的那棵不刪
        self.assertEqual(g.last_worktree_removed, [old, mid])
        self.assertLessEqual(g.usage_mb, 95)
        reasons = {os.path.basename(u["path"]): u["reason"] for u in g.undeletable_worktrees}
        self.assertNotIn("wt_old", reasons)          # 別棵／根的行程不該把最舊那棵寫成刪不掉
        self.assertNotIn("wt_mid", reasons)
        self.assertIn("活行程", reasons["wt_busy"])

    def test_worktree_stage2_not_run_under_quota(self):
        p, _r = self.tree("wt_a", 50, 80)         # 80 ≤ 100：不超額，第二階段不跑
        g = self.wt_guard()
        g.sweep(set())
        self.assertTrue(os.path.exists(p))
        self.assertEqual(g.undeletable_worktrees, [])

    def _one_blocked_tree(self, *, age_h=50, setup=None, procs=(), prot=(), kw=None):
        p, _r = self.tree("wt_a", age_h, 150)
        fake = FakeGit()
        if setup:
            setup(fake, p)
        g = self.wt_guard(fake=fake, procs=procs, **(kw or {}))
        g.sweep({os.path.realpath(p)} if prot else set())
        return g, p

    def test_worktree_stage2_keeps_leased_or_queued(self):
        g, p = self._one_blocked_tree(prot=True)
        self.assertTrue(os.path.exists(p))
        self.assertEqual(g.undeletable_worktrees[0]["path"], p)
        self.assertIn("租約或排隊", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_keeps_live_process(self):
        p, _r = self.tree("wt_a", 50, 150)
        g = self.wt_guard(procs=[p + "/sub"])         # 活行程 cwd 指到工作樹裡面
        g.sweep(set())
        self.assertTrue(os.path.exists(p))
        self.assertIn("活行程", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_keeps_recently_modified(self):
        g, p = self._one_blocked_tree(age_h=1)        # 1 小時前才動過，未滿 24 小時
        self.assertTrue(os.path.exists(p))
        self.assertIn("沒有檔案改動", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_dirty_git_kept_and_listed(self):
        g, p = self._one_blocked_tree(setup=lambda f, x: f.dirty.add(x))
        self.assertTrue(os.path.exists(p))
        self.assertIn("不乾淨", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_unpushed_kept_and_listed(self):
        g, p = self._one_blocked_tree(setup=lambda f, x: f.unpushed.__setitem__(x, "2"))
        self.assertTrue(os.path.exists(p))
        self.assertIn("未推上遠端", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_no_remote_ref_kept(self):
        g, p = self._one_blocked_tree(setup=lambda f, x: f.no_remote.add(x))
        self.assertTrue(os.path.exists(p))
        self.assertIn("沒有遠端對應", g.undeletable_worktrees[0]["reason"])

    def test_worktree_stage2_real_git_dirty_unpushed_kept_clean_removed(self):
        if not shutil.which("git"):
            self.skipTest("沒有 git")
        trees = os.path.join(self.tmp, "trees")
        os.makedirs(trees)
        env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t",
                   GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")

        def git(cwd, *a):
            subprocess.run(["git"] + list(a), cwd=cwd, check=True, env=env,
                           capture_output=True, text=True)

        bare = os.path.join(self.tmp, "origin.git")
        subprocess.run(["git", "init", "--bare", "-q", "-b", "main", bare], check=True, env=env)
        seed = os.path.join(self.tmp, "seed")
        git(self.tmp, "clone", "-q", bare, seed)
        with open(os.path.join(seed, "f"), "w") as fh:
            fh.write("x\n")
        git(seed, "add", ".")
        git(seed, "commit", "-q", "-m", "init")
        git(seed, "push", "-q", "origin", "main")
        main = os.path.join(self.tmp, "mainrepo")
        git(self.tmp, "clone", "-q", bare, main)
        made = {}
        for name, br in (("wt_clean", "dev/clean"), ("wt_dirty", "dev/dirty"), ("wt_unp", "dev/unp")):
            p = os.path.join(trees, name)
            git(main, "worktree", "add", "-q", "-b", br, p, "main")
            git(p, "push", "-q", "-u", "origin", br)
            made[name] = p
            self.sizes[os.path.abspath(p)] = 80
        with open(os.path.join(made["wt_dirty"], "f"), "w") as fh:
            fh.write("dirty\n")                       # 未提交改動
        with open(os.path.join(made["wt_unp"], "g"), "w") as fh:
            fh.write("new\n")
        git(made["wt_unp"], "add", ".")
        git(made["wt_unp"], "commit", "-q", "-m", "local only")   # 已提交但沒推
        for p in made.values():                       # 全部老化超過 24 小時
            t = time.time() - 25 * 3600
            for r, ds, fs in os.walk(p):
                for n in ds + fs:
                    os.utime(os.path.join(r, n), (t, t))
                os.utime(r, (t, t))
            os.utime(p, (t, t))
        g = DiskGuard(cfg(disk_measure_paths=[trees], disk_worktree_globs=[os.path.join(trees, "wt_*")]),
                      self.wt, procs=lambda: [], du=self.du, free_mb=lambda p: 10 ** 7)   # 真 git
        g.sweep(set())                                # 假用量 240 > 100；只有 clean 那棵五條件全過
        self.assertFalse(os.path.exists(made["wt_clean"]))
        self.assertTrue(os.path.exists(made["wt_dirty"]))
        self.assertTrue(os.path.exists(made["wt_unp"]))
        reasons = {os.path.basename(u["path"]): u["reason"] for u in g.undeletable_worktrees}
        self.assertIn("不乾淨", reasons["wt_dirty"])
        self.assertIn("未推上遠端", reasons["wt_unp"])
        listed = subprocess.run(["git", "-C", main, "worktree", "list", "--porcelain"],
                                capture_output=True, text=True, env=env).stdout
        self.assertNotIn("wt_clean", listed)          # git 登記也清掉了

    # ---------- 第 1、2 類豁免與外部刪除 ----------
    def test_stage2_class2_cherry_all_minus_deleted_and_plus_kept(self):
        p1, root = self.tree("wt_c2pos", 30, 150)
        fake1 = FakeGit()
        fake1.unpushed[p1] = "2"
        fake1.cherry[p1] = (0, "- " + "c" * 40 + "\n- " + "d" * 40 + "\n")   # 全 `-`：內容已在遠端
        g1 = self.wt_guard(fake=fake1)
        g1.sweep(set())
        self.assertFalse(os.path.exists(p1))
        p2, _ = self.tree("wt_c2neg", 30, 150, root)
        fake2 = FakeGit()
        fake2.unpushed[p2] = "2"
        fake2.cherry[p2] = (0, "+ " + "c" * 40 + "\n- " + "d" * 40 + "\n")   # 有一個是遠端沒有的內容
        g2 = self.wt_guard(fake=fake2)
        g2.sweep(set())
        self.assertTrue(os.path.exists(p2))
        self.assertIn("未推上遠端", g2.undeletable_worktrees[0]["reason"])

    def test_stage2_class1_own_shas_and_mixed_kept(self):
        sa, sb = "0" * 38 + "aa", "0" * 38 + "bb"
        p1, root = self.tree("wt_c1pos", 30, 150)
        fake1 = FakeGit()
        fake1.ahead[p1] = [sa, sb]
        g1 = self.wt_guard(fake=fake1)
        g1.own_shas = {sa, sb}                                    # 全部是排隊器自己產的（狀態檔快照）
        g1.sweep(set())
        self.assertFalse(os.path.exists(p1))
        p2, _ = self.tree("wt_c1neg", 30, 150, root)
        fake2 = FakeGit()
        fake2.ahead[p2] = [sa, sb]                                # sb 不是排隊器產的（開發串的提交在上面）
        g2 = self.wt_guard(fake=fake2)
        g2.own_shas = {sa}
        g2.sweep(set())
        self.assertTrue(os.path.exists(p2))
        self.assertIn("未推上遠端", g2.undeletable_worktrees[0]["reason"])

    def test_stage2_class1_jet_identity_deleted(self):
        sa, sb = "0" * 38 + "cc", "0" * 38 + "dd"
        p, _r = self.tree("wt_c1id", 30, 150)
        fake = FakeGit()
        fake.ahead[p] = [sa, sb]
        fake.ident = {sa: JET_IDENT, sb: JET_IDENT}               # 作者＋提交者都是排隊器身分
        g = self.wt_guard(fake=fake)
        g.sweep(set())
        self.assertFalse(os.path.exists(p))

    def test_stage2_target_85pct_stops(self):
        old, root = self.tree("wt_a", 36, 40)
        mid, _ = self.tree("wt_b", 34, 40, root)
        new, _ = self.tree("wt_c", 32, 40, root)
        g = self.wt_guard(disk_worktree_target_ratio=0.85)        # 用量 120 > 100；刪最舊 40 → 80 ≤ 85 就停
        g.sweep(set())
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.exists(mid))
        self.assertTrue(os.path.exists(new))
        self.assertLessEqual(g.usage_mb, 85)

    def test_stage2_externally_deleted_tree_treated_as_cleaned(self):
        p, _r = self.tree("wt_gone", 50, 150)
        fake = FakeGit()
        fake.delete_on_status.add(p)              # 分類中途目錄被外部（每日腳本）刪掉
        g = self.wt_guard(fake=fake)
        g.sweep(set())                             # 不報錯
        self.assertFalse(os.path.exists(p))
        self.assertEqual(g.last_worktree_removed, [p])   # 當成已清
        self.assertEqual(g.undeletable_worktrees, [])

    def test_undeletable_carries_branch_and_size(self):
        g, p = self._one_blocked_tree(setup=lambda f, x: f.dirty.add(x))
        e = g.undeletable_worktrees[0]
        self.assertEqual(e["path"], p)
        self.assertEqual(e["branch"], "dev/x")
        self.assertEqual(e["size_mb"], 150)

    # ---------- blocked: disk ----------
    def test_blocked_disk_appears_after_10min_and_clears(self):
        now = [100000.0]
        g = self.guard(clock=lambda: now[0])
        g.usage_mb = 150
        g.undeletable_worktrees = [{"path": "/x/wt_a", "reason": "git status 不乾淨（有未提交改動）"}]
        self.assertIsNone(g.note_blocked(0))          # 沒有排隊單不叫
        self.assertIsNone(g.note_blocked(3))          # 剛開始超額又有單：還沒滿 10 分鐘
        now[0] += 599
        self.assertIsNone(g.note_blocked(3))
        now[0] += 1
        b = g.note_blocked(3)
        self.assertEqual(b["blocked"], "disk")
        self.assertEqual((b["usage_mb"], b["quota_mb"], b["waited_min"]), (150, 100, 10))
        self.assertEqual(b["undeletable"][0]["path"], "/x/wt_a")
        self.assertEqual(g.info()["blocked"]["blocked"], "disk")
        now[0] += 120
        self.assertEqual(g.note_blocked(3)["waited_min"], 12)
        g.usage_mb = 90                               # 降回額度內：出警自動消失
        self.assertIsNone(g.note_blocked(3))
        self.assertIsNone(g.blocked_info)
        g.usage_mb = 150                              # 再超額、單被派走（pending=0）也清
        g.note_blocked(3)
        self.assertIsNone(g.note_blocked(0))
        self.assertIsNone(g.blocked_info)


if __name__ == "__main__":
    unittest.main()
