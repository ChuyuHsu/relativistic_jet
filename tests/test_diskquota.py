"""磁碟額度與自動清理（jet/diskquota.py）。"""
import os
import tempfile
import time
import unittest
from types import SimpleNamespace

from jet.diskquota import DiskGuard, _in_use_by_procs


def cfg(**kw):
    d = dict(disk_quota_mb=100, disk_measure_paths=[], disk_idle_globs=[], disk_idle_exclude=[], disk_idle_marker=[], disk_target_ratio=0.9,
             disk_floor_free_mb=0, disk_sweep_s=600, disk_min_age_s=1800, disk_idle_age_s=86400, disk_idle_owner_up=2)
    d.update(kw)
    return SimpleNamespace(**d)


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

    def guard(self, procs=(), **kw):
        g = DiskGuard(cfg(**kw), self.wt, procs=lambda: list(procs), du=self.du, free_mb=lambda p: 10 ** 7)
        return g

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


if __name__ == "__main__":
    unittest.main()
